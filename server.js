require("dotenv").config();

const express = require("express");
const cors = require("cors");
const path = require("path");
const { Pool } = require("pg");
const { randomUUID, randomBytes } = require("crypto");

const { McpServer } = require("@modelcontextprotocol/sdk/server/mcp.js");
const { StreamableHTTPServerTransport } = require("@modelcontextprotocol/sdk/server/streamableHttp.js");
const { z } = require("zod");

const app = express();
const PORT = process.env.PORT || 3000;

app.use(cors());
app.use(express.json({ limit: "1mb" }));
app.use(express.static(path.join(__dirname, "public")));

const pool = new Pool({
    connectionString: process.env.DATABASE_URL,
    ssl: process.env.NODE_ENV === "production"
        ? { rejectUnauthorized: false }
        : false
});

const STATUSES = ["Draft", "Sent", "Accepted", "Rejected", "Changes Requested"];

const createSchema = z.object({
    clientName: z.string().trim().min(1).max(120),
    clientEmail: z.string().trim().email().max(200).optional().or(z.literal("")),
    projectTitle: z.string().trim().min(1).max(180),
    content: z.string().trim().min(1).max(30000),
    amount: z.number().min(0),
    currency: z.enum(["USD", "INR", "EUR", "GBP"]).default("USD"),
    timeline: z.string().max(120).default("Not specified"),
    status: z.enum(["Draft", "Sent", "Accepted", "Rejected", "Changes Requested"]).default("Draft")
});

const updateSchema = z.object({
    clientName: z.string().trim().min(1).max(120).optional(),
    clientEmail: z.string().trim().email().max(200).optional().or(z.literal("")),
    projectTitle: z.string().trim().min(1).max(180).optional(),
    content: z.string().trim().min(1).max(30000).optional(),
    amount: z.number().min(0).optional(),
    currency: z.enum(["USD", "INR", "EUR", "GBP"]).optional(),
    timeline: z.string().max(120).optional(),
    status: z.enum(["Draft", "Sent", "Accepted", "Rejected", "Changes Requested"]).optional()
});

async function ensureClient(name, email) {
    const cleanName = String(name || "").trim();
    const cleanEmail = String(email || "").trim();

    const existing = await pool.query(
        `SELECT id FROM clients
         WHERE LOWER(TRIM(name)) = LOWER(TRIM($1))
         AND COALESCE(LOWER(TRIM(email)), '') = COALESCE(LOWER(TRIM($2)), '')
         LIMIT 1`,
        [cleanName, cleanEmail]
    );

    if (!existing.rows.length) {
        await pool.query(
            `INSERT INTO clients (id, name, email) VALUES ($1, $2, $3)`,
            [randomUUID(), cleanName, cleanEmail || null]
        );
    }
}

function formatProposal(row) {
    return {
        id: row.id,
        clientName: row.client_name,
        clientEmail: row.client_email || "",
        projectTitle: row.project_title,
        content: row.content,
        amount: Number(row.amount),
        currency: row.currency,
        timeline: row.timeline,
        status: row.status,
        shareToken: row.share_token || "",
        sentAt: row.sent_at || null,
        responseNote: row.response_note || "",
        respondedAt: row.responded_at || null,
        createdAt: row.created_at,
        updatedAt: row.updated_at
    };
}

function toolResult(data) {
    return {
        content: [{ type: "text", text: JSON.stringify(data, null, 2) }]
    };
}

function toolError(message) {
    return {
        content: [{ type: "text", text: message }],
        isError: true
    };
}

// DATABASE SETUP

async function initializeDatabase() {
    await pool.query(`
        CREATE TABLE IF NOT EXISTS proposals (
            id UUID PRIMARY KEY,
            client_name VARCHAR(120) NOT NULL,
            client_email VARCHAR(200),
            project_title VARCHAR(180) NOT NULL,
            content TEXT NOT NULL,
            amount NUMERIC(14,2) NOT NULL DEFAULT 0,
            currency VARCHAR(3) NOT NULL DEFAULT 'USD',
            timeline VARCHAR(120) NOT NULL DEFAULT 'Not specified',
            status VARCHAR(30) NOT NULL DEFAULT 'Draft',
            share_token TEXT UNIQUE,
            sent_at TIMESTAMPTZ,
            response_note TEXT,
            responded_at TIMESTAMPTZ,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            CONSTRAINT valid_proposal_status
                CHECK (status IN ('Draft', 'Sent', 'Accepted', 'Rejected', 'Changes Requested'))
        );
    `);

    await pool.query(`ALTER TABLE proposals ADD COLUMN IF NOT EXISTS share_token TEXT`);
    await pool.query(`ALTER TABLE proposals ADD COLUMN IF NOT EXISTS sent_at TIMESTAMPTZ`);
    await pool.query(`ALTER TABLE proposals ADD COLUMN IF NOT EXISTS response_note TEXT`);
    await pool.query(`ALTER TABLE proposals ADD COLUMN IF NOT EXISTS responded_at TIMESTAMPTZ`);
    await pool.query(`ALTER TABLE proposals ALTER COLUMN status TYPE VARCHAR(30)`);
    await pool.query(`ALTER TABLE proposals DROP CONSTRAINT IF EXISTS valid_proposal_status`);
    await pool.query(`
        ALTER TABLE proposals
        ADD CONSTRAINT valid_proposal_status
        CHECK (status IN ('Draft', 'Sent', 'Accepted', 'Rejected', 'Changes Requested'))
    `);
    await pool.query(`
        CREATE UNIQUE INDEX IF NOT EXISTS proposals_share_token_idx
        ON proposals(share_token)
        WHERE share_token IS NOT NULL
    `);

    await pool.query(`
        CREATE TABLE IF NOT EXISTS clients (
            id UUID PRIMARY KEY,
            name VARCHAR(120) NOT NULL,
            email VARCHAR(200),
            company VARCHAR(180),
            phone VARCHAR(40),
            notes TEXT,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        );
    `);

    await pool.query(`
        INSERT INTO clients (id, name, email)
        SELECT gen_random_uuid(), p.client_name, NULLIF(p.client_email, '')
        FROM proposals p
        WHERE NOT EXISTS (
            SELECT 1 FROM clients c
            WHERE LOWER(TRIM(c.name)) = LOWER(TRIM(p.client_name))
            AND COALESCE(LOWER(TRIM(c.email)), '') =
                COALESCE(LOWER(TRIM(p.client_email)), '')
        )
        GROUP BY p.client_name, p.client_email
    `);

    await pool.query(`
        CREATE INDEX IF NOT EXISTS proposals_created_at_idx
        ON proposals(created_at DESC)
    `);

    console.log("PostgreSQL database connected.");
}

// PROPOSALS API

app.get("/api/health", async (req, res) => {
    try {
        await pool.query("SELECT 1");
        res.json({ status: "ok", database: "connected" });
    } catch (error) {
        res.status(500).json({ status: "error", message: "Database unavailable" });
    }
});

app.get("/api/proposals", async (req, res) => {
    try {
        const { status, search } = req.query;
        let query = "SELECT * FROM proposals WHERE 1=1";
        const values = [];

        if (status && STATUSES.includes(status)) {
            values.push(status);
            query += ` AND status = $${values.length}`;
        }

        if (search) {
            values.push(`%${String(search).slice(0, 120)}%`);
            query += ` AND (client_name ILIKE $${values.length} OR project_title ILIKE $${values.length})`;
        }

        query += " ORDER BY created_at DESC";

        const result = await pool.query(query, values);
        res.json(result.rows.map(formatProposal));
    } catch (error) {
        console.error("GET proposals:", error);
        res.status(500).json({ error: "Could not retrieve proposals." });
    }
});

app.get("/api/proposals/:id", async (req, res) => {
    try {
        const result = await pool.query(
            "SELECT * FROM proposals WHERE id = $1",
            [req.params.id]
        );

        if (!result.rows.length) {
            return res.status(404).json({ error: "Proposal not found." });
        }

        res.json(formatProposal(result.rows[0]));
    } catch (error) {
        console.error("GET proposal:", error);
        res.status(500).json({ error: "Could not retrieve proposal." });
    }
});

app.post("/api/proposals", async (req, res) => {
    try {
        const data = createSchema.parse(req.body);
        await ensureClient(data.clientName, data.clientEmail);
        const id = randomUUID();

        const result = await pool.query(
            `INSERT INTO proposals
                (id, client_name, client_email, project_title, content,
                 amount, currency, timeline, status)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
             RETURNING *`,
            [
                id,
                data.clientName,
                data.clientEmail || null,
                data.projectTitle,
                data.content,
                data.amount,
                data.currency,
                data.timeline,
                data.status
            ]
        );

        res.status(201).json(formatProposal(result.rows[0]));
    } catch (error) {
        if (error instanceof z.ZodError) {
            return res.status(400).json({ error: error.issues[0].message });
        }

        console.error("CREATE proposal:", error);
        res.status(500).json({ error: "Could not create proposal." });
    }
});
app.put("/api/proposals/:id", async (req, res) => {
    try {
        const data = updateSchema.parse(req.body);

        const fields = {
            clientName: "client_name",
            clientEmail: "client_email",
            projectTitle: "project_title",
            content: "content",
            amount: "amount",
            currency: "currency",
            timeline: "timeline",
            status: "status"
        };

        const values = [];
        const updates = [];

        for (const [key, column] of Object.entries(fields)) {
            if (data[key] !== undefined) {
                values.push(data[key] === "" && key === "clientEmail" ? null : data[key]);
                updates.push(`${column} = $${values.length}`);
            }
        }

        if (!updates.length) {
            return res.status(400).json({ error: "No fields supplied." });
        }

        values.push(req.params.id);

        const result = await pool.query(
            `UPDATE proposals
             SET ${updates.join(", ")}, updated_at = NOW()
             WHERE id = $${values.length}
             RETURNING *`,
            values
        );

        if (!result.rows.length) {
            return res.status(404).json({ error: "Proposal not found." });
        }

        res.json(formatProposal(result.rows[0]));
    } catch (error) {
        if (error instanceof z.ZodError) {
            return res.status(400).json({ error: error.issues[0].message });
        }

        console.error("UPDATE proposal:", error);
        res.status(500).json({ error: "Could not update proposal." });
    }
});

app.delete("/api/proposals/:id", async (req, res) => {
    try {
        const result = await pool.query(
            "DELETE FROM proposals WHERE id = $1 RETURNING id",
            [req.params.id]
        );

        if (!result.rows.length) {
            return res.status(404).json({ error: "Proposal not found." });
        }

        res.json({ success: true, id: req.params.id });
    } catch (error) {
        console.error("DELETE proposal:", error);
        res.status(500).json({ error: "Could not delete proposal." });
    }
});

// CUSTOMER-FACING PROPOSAL AND EMAIL

const BREVO_SEND_EMAIL_URL = "https://api.brevo.com/v3/smtp/email";

function getBrevoConfig() {
    const required = ["BREVO_API_KEY", "FROM_EMAIL"];
    const missing = required.filter(key => !process.env[key]);

    if (missing.length) {
        throw new Error(`Email is not configured. Missing: ${missing.join(", ")}`);
    }

    return {
        apiKey: process.env.BREVO_API_KEY,
        fromEmail: process.env.FROM_EMAIL
    };
}

// Sends a transactional email via Brevo's HTTPS API (replaces the former
// Nodemailer/SMTP transport). Throws with a clear message on any failure,
// and never logs or returns the API key.
async function sendViaBrevo({ to, subject, text, html }) {
    const { apiKey, fromEmail } = getBrevoConfig();

    let response;

    try {
        response = await fetch(BREVO_SEND_EMAIL_URL, {
            method: "POST",
            headers: {
                "api-key": apiKey,
                "Content-Type": "application/json",
                "Accept": "application/json"
            },
            body: JSON.stringify({
                sender: {
                    name: process.env.BUSINESS_NAME || "Our Team",
                    email: fromEmail
                },
                to: [{ email: to }],
                subject,
                textContent: text,
                htmlContent: html
            })
        });
    } catch (networkError) {
        console.error("Brevo request failed:", networkError);
        throw new Error("Could not reach the email service. Please try again.");
    }

    if (!response.ok) {
        let details = "";

        try {
            const body = await response.json();
            details = body?.message || body?.code || "";
        } catch {
            // response body wasn't JSON; fall back to status text only
        }

        console.error(
            `Brevo send failed: ${response.status} ${response.statusText}${details ? ` - ${details}` : ""}`
        );

        throw new Error(
            `Email could not be sent (Brevo ${response.status}).${details ? ` ${details}` : ""}`
        );
    }

    return response.json().catch(() => ({}));
}

function escapeEmailHtml(value) {
    return String(value ?? "").replace(/[&<>"']/g, character => ({
        "&": "&amp;",
        "<": "&lt;",
        ">": "&gt;",
        '"': "&quot;",
        "'": "&#39;"
    })[character]);
}

async function sendProposalById(proposalId) {
    const result = await pool.query(
        "SELECT * FROM proposals WHERE id = $1",
        [proposalId]
    );

    if (!result.rows.length) {
        throw new Error("Proposal not found.");
    }

    const proposal = result.rows[0];

    if (!proposal.client_email) {
        throw new Error("Add the client's email address before sending.");
    }

    const token = proposal.share_token || randomBytes(32).toString("hex");

    const baseUrl = (
        process.env.APP_BASE_URL || `http://localhost:${PORT}`
    ).replace(/\/$/, "");

    const link = `${baseUrl}/p/${token}`;

    await sendViaBrevo({
        to: proposal.client_email,
        subject: `Proposal: ${proposal.project_title}`,

        text: `Hello ${proposal.client_name},

Please review our proposal for ${proposal.project_title}.

Project: ${proposal.project_title}
Price: ${proposal.currency} ${Number(proposal.amount).toLocaleString("en-IN")}
Timeline: ${proposal.timeline}

View proposal and respond: ${link}

Regards,
${process.env.BUSINESS_NAME || "Our Team"}`,

        html: `
            <div style="font-family:Arial,sans-serif;max-width:620px;margin:auto;color:#1f2937">
                <h2>Proposal for ${escapeEmailHtml(proposal.project_title)}</h2>
                <p>Hello ${escapeEmailHtml(proposal.client_name)},</p>
                <p>Please review our proposal for your project.</p>
                <p>
                    <b>Project:</b> ${escapeEmailHtml(proposal.project_title)}<br>
                    <b>Price:</b> ${escapeEmailHtml(proposal.currency)}
                    ${Number(proposal.amount).toLocaleString("en-IN")}<br>
                    <b>Timeline:</b> ${escapeEmailHtml(proposal.timeline)}
                </p>
                <p>
                    <a href="${link}"
                       style="display:inline-block;background:#6259e8;color:#fff;padding:12px 20px;border-radius:8px;text-decoration:none">
                       View proposal
                    </a>
                </p>
                <p>Regards,<br>${escapeEmailHtml(process.env.BUSINESS_NAME || "Our Team")}</p>
            </div>
        `
    });

    const updated = await pool.query(
        `UPDATE proposals
         SET share_token = $1,
             status = 'Sent',
             sent_at = NOW(),
             response_note = NULL,
             responded_at = NULL,
             updated_at = NOW()
         WHERE id = $2
         RETURNING *`,
        [token, proposalId]
    );

    return {
        proposal: formatProposal(updated.rows[0]),
        link,
        sentTo: proposal.client_email
    };
}

app.post("/api/proposals/:id/send", async (req, res) => {
    try {
        const result = await sendProposalById(req.params.id);
        res.json({ success: true, ...result });
    } catch (error) {
        console.error("SEND proposal:", error);
        res.status(400).json({
            error: error.message || "Could not send proposal."
        });
    }
});

app.get("/api/public/proposals/:token", async (req, res) => {
    try {
        const result = await pool.query(
            "SELECT * FROM proposals WHERE share_token = $1",
            [req.params.token]
        );

        if (!result.rows.length) {
            return res.status(404).json({
                error: "This proposal link is invalid or expired."
            });
        }

        const proposal = result.rows[0];

        res.json({
            clientName: proposal.client_name,
            projectTitle: proposal.project_title,
            content: proposal.content,
            amount: Number(proposal.amount),
            currency: proposal.currency,
            timeline: proposal.timeline,
            status: proposal.status,
            sentAt: proposal.sent_at,
            responseNote: proposal.response_note || ""
        });
    } catch (error) {
        console.error("GET public proposal:", error);
        res.status(500).json({ error: "Could not load proposal." });
    }
});

app.post("/api/public/proposals/:token/respond", async (req, res) => {
    try {
        const action = String(req.body.action || "");
        const note = String(req.body.note || "").trim().slice(0, 5000);

        const statuses = {
            accept: "Accepted",
            reject: "Rejected",
            changes: "Changes Requested"
        };

        if (!statuses[action]) {
            return res.status(400).json({
                error: "Choose accept, reject or changes."
            });
        }

        if (action === "changes" && !note) {
            return res.status(400).json({
                error: "Please describe the changes you need."
            });
        }

        const result = await pool.query(
            `UPDATE proposals
             SET status = $1,
                 response_note = $2,
                 responded_at = NOW(),
                 updated_at = NOW()
             WHERE share_token = $3
               AND status = 'Sent'
             RETURNING id, status`,
            [statuses[action], note || null, req.params.token]
        );

        if (!result.rows.length) {
            return res.status(409).json({
                error: "This proposal has already received a response or is no longer available."
            });
        }

        res.json({
            success: true,
            status: result.rows[0].status
        });
    } catch (error) {
        console.error("POST proposal response:", error);
        res.status(500).json({
            error: "Could not save your response."
        });
    }
});

app.get("/p/:token", (req, res) => {
    res.sendFile(path.join(__dirname, "public", "proposal.html"));
});
// CLIENTS API

app.get("/api/clients", async (req, res) => {
    try {
        const result = await pool.query(`
            SELECT c.*, COUNT(p.id)::int AS proposal_count
            FROM clients c
            LEFT JOIN proposals p
                ON LOWER(TRIM(p.client_name)) = LOWER(TRIM(c.name))
                AND COALESCE(LOWER(TRIM(p.client_email)), '') =
                    COALESCE(LOWER(TRIM(c.email)), '')
            GROUP BY c.id
            ORDER BY c.created_at DESC
        `);

        res.json(result.rows.map(row => ({
            id: row.id,
            name: row.name,
            email: row.email || "",
            company: row.company || "",
            phone: row.phone || "",
            notes: row.notes || "",
            proposalCount: row.proposal_count,
            createdAt: row.created_at
        })));
    } catch (error) {
        console.error("GET clients:", error);
        res.status(500).json({ error: "Could not retrieve clients." });
    }
});

app.get("/api/clients/:id", async (req, res) => {
    try {
        const client = await pool.query(
            "SELECT * FROM clients WHERE id = $1",
            [req.params.id]
        );

        if (!client.rows.length) {
            return res.status(404).json({ error: "Client not found." });
        }

        const c = client.rows[0];

        const proposals = await pool.query(
            `SELECT * FROM proposals
             WHERE LOWER(TRIM(client_name)) = LOWER(TRIM($1))
             AND COALESCE(LOWER(TRIM(client_email)), '') =
                 COALESCE(LOWER(TRIM($2)), '')
             ORDER BY created_at DESC`,
            [c.name, c.email]
        );

        res.json({
            client: {
                id: c.id,
                name: c.name,
                email: c.email || "",
                company: c.company || "",
                phone: c.phone || "",
                notes: c.notes || ""
            },
            proposals: proposals.rows.map(formatProposal)
        });
    } catch (error) {
        console.error("GET client:", error);
        res.status(500).json({ error: "Could not retrieve client." });
    }
});

app.post("/api/clients", async (req, res) => {
    try {
        const name = String(req.body.name || "").trim();
        const email = String(req.body.email || "").trim();

        if (!name) {
            return res.status(400).json({ error: "Client name is required." });
        }

        if (name.length > 120 || email.length > 200) {
            return res.status(400).json({ error: "Client details are too long." });
        }

        const existing = await pool.query(
            `SELECT id FROM clients
             WHERE LOWER(TRIM(name)) = LOWER(TRIM($1))
             AND COALESCE(LOWER(TRIM(email)), '') =
                 COALESCE(LOWER(TRIM($2)), '')`,
            [name, email]
        );

        if (existing.rows.length) {
            return res.status(409).json({ error: "This client already exists." });
        }

        const result = await pool.query(
            `INSERT INTO clients
                (id, name, email, company, phone, notes)
             VALUES ($1, $2, $3, $4, $5, $6)
             RETURNING *`,
            [
                randomUUID(),
                name,
                email || null,
                String(req.body.company || "").trim() || null,
                String(req.body.phone || "").trim() || null,
                String(req.body.notes || "").trim() || null
            ]
        );

        const c = result.rows[0];

        res.status(201).json({
            id: c.id,
            name: c.name,
            email: c.email || "",
            company: c.company || "",
            phone: c.phone || "",
            notes: c.notes || "",
            proposalCount: 0,
            createdAt: c.created_at
        });
    } catch (error) {
        console.error("CREATE client:", error);
        res.status(500).json({ error: "Could not create client." });
    }
});

app.put("/api/clients/:id", async (req, res) => {
    try {
        const name = String(req.body.name || "").trim();
        const email = String(req.body.email || "").trim();

        if (!name) {
            return res.status(400).json({ error: "Client name is required." });
        }

        const result = await pool.query(
            `UPDATE clients
             SET name = $1,
                 email = $2,
                 company = $3,
                 phone = $4,
                 notes = $5,
                 updated_at = NOW()
             WHERE id = $6
             RETURNING *`,
            [
                name,
                email || null,
                String(req.body.company || "").trim() || null,
                String(req.body.phone || "").trim() || null,
                String(req.body.notes || "").trim() || null,
                req.params.id
            ]
        );

        if (!result.rows.length) {
            return res.status(404).json({ error: "Client not found." });
        }

        const c = result.rows[0];

        res.json({
            id: c.id,
            name: c.name,
            email: c.email || "",
            company: c.company || "",
            phone: c.phone || "",
            notes: c.notes || ""
        });
    } catch (error) {
        console.error("UPDATE client:", error);
        res.status(500).json({ error: "Could not update client." });
    }
});

app.delete("/api/clients/:id", async (req, res) => {
    try {
        const result = await pool.query(
            "DELETE FROM clients WHERE id = $1 RETURNING id",
            [req.params.id]
        );

        if (!result.rows.length) {
            return res.status(404).json({ error: "Client not found." });
        }

        res.json({ success: true });
    } catch (error) {
        console.error("DELETE client:", error);
        res.status(500).json({ error: "Could not delete client." });
    }
});

app.get("/api/summary", async (req, res) => {
    try {
        const result = await pool.query(`
            SELECT
                COUNT(*)::int AS total,
                COUNT(*) FILTER (WHERE status = 'Draft')::int AS draft,
                COUNT(*) FILTER (WHERE status = 'Sent')::int AS sent,
                COUNT(*) FILTER (WHERE status = 'Accepted')::int AS accepted,
                COUNT(*) FILTER (WHERE status = 'Rejected')::int AS rejected,
                COALESCE(SUM(amount), 0)::numeric AS total_value
            FROM proposals
        `);

        const row = result.rows[0];

        res.json({
            total: row.total,
            draft: row.draft,
            sent: row.sent,
            accepted: row.accepted,
            rejected: row.rejected,
            totalValue: Number(row.total_value)
        });
    } catch (error) {
        console.error("SUMMARY:", error);
        res.status(500).json({ error: "Could not load summary." });
    }
});

// MCP SERVER — CLAUDE

function createDealDeskMcpServer() {
    const server = new McpServer({
        name: "DealDesk",
        version: "1.0.0"
    });

    server.registerTool(
        "create_proposal",
        {
            description: "Create and save a proposal in DealDesk.",
            inputSchema: {
                clientName: z.string().min(1).max(120),
                clientEmail: z.string().email().optional(),
                projectTitle: z.string().min(1).max(180),
                content: z.string().min(1).max(30000),
                amount: z.number().min(0),
                currency: z.enum(["USD", "INR", "EUR", "GBP"]).default("USD"),
                timeline: z.string().max(120).default("Not specified")
            }
        },
        async (data) => {
            try {
                await ensureClient(data.clientName, data.clientEmail);
                const id = randomUUID();

                const result = await pool.query(
                    `INSERT INTO proposals
                        (id, client_name, client_email, project_title,
                         content, amount, currency, timeline)
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
                     RETURNING *`,
                    [
                        id,
                        data.clientName,
                        data.clientEmail || null,
                        data.projectTitle,
                        data.content,
                        data.amount,
                        data.currency,
                        data.timeline
                    ]
                );

                return toolResult({
                    success: true,
                    message: "Proposal created successfully.",
                    proposal: formatProposal(result.rows[0])
                });
            } catch (error) {
                console.error(error);
                return toolError("Could not create proposal.");
            }
        }
    );
    server.registerTool(
        "get_proposals",
        {
            description: "Find proposals by ID, client, status or date range.",
            inputSchema: {
                id: z.string().uuid().optional(),
                clientName: z.string().optional(),
                status: z.enum(["Draft", "Sent", "Accepted", "Rejected", "Changes Requested"]).optional(),
                fromDate: z.string().optional(),
                toDate: z.string().optional()
            }
        },
        async (filters) => {
            try {
                const values = [];
                const conditions = [];

                if (filters.id) {
                    values.push(filters.id);
                    conditions.push(`id = $${values.length}`);
                }

                if (filters.clientName) {
                    values.push(`%${filters.clientName}%`);
                    conditions.push(`client_name ILIKE $${values.length}`);
                }

                if (filters.status) {
                    values.push(filters.status);
                    conditions.push(`status = $${values.length}`);
                }

                if (filters.fromDate) {
                    values.push(filters.fromDate);
                    conditions.push(`created_at >= $${values.length}::date`);
                }

                if (filters.toDate) {
                    values.push(filters.toDate);
                    conditions.push(`created_at < ($${values.length}::date + INTERVAL '1 day')`);
                }

                const where = conditions.length
                    ? `WHERE ${conditions.join(" AND ")}`
                    : "";

                const result = await pool.query(
                    `SELECT * FROM proposals ${where}
                     ORDER BY created_at DESC LIMIT 100`,
                    values
                );

                return toolResult({
                    count: result.rows.length,
                    proposals: result.rows.map(formatProposal)
                });
            } catch (error) {
                console.error(error);
                return toolError("Could not retrieve proposals.");
            }
        }
    );

    server.registerTool(
        "update_proposal",
        {
            description: "Edit proposal information or content using its ID.",
            inputSchema: {
                id: z.string().uuid(),
                clientName: z.string().min(1).max(120).optional(),
                clientEmail: z.string().email().optional(),
                projectTitle: z.string().min(1).max(180).optional(),
                content: z.string().min(1).max(30000).optional(),
                amount: z.number().min(0).optional(),
                currency: z.enum(["USD", "INR", "EUR", "GBP"]).optional(),
                timeline: z.string().max(120).optional()
            }
        },
        async ({ id, ...data }) => {
            try {
                const columns = {
                    clientName: "client_name",
                    clientEmail: "client_email",
                    projectTitle: "project_title",
                    content: "content",
                    amount: "amount",
                    currency: "currency",
                    timeline: "timeline"
                };

                const values = [];
                const updates = [];

                for (const [key, column] of Object.entries(columns)) {
                    if (data[key] !== undefined) {
                        values.push(data[key]);
                        updates.push(`${column} = $${values.length}`);
                    }
                }

                if (!updates.length) {
                    return toolError("Provide at least one field to update.");
                }

                values.push(id);

                const result = await pool.query(
                    `UPDATE proposals
                     SET ${updates.join(", ")}, updated_at = NOW()
                     WHERE id = $${values.length}
                     RETURNING *`,
                    values
                );

                if (!result.rows.length) {
                    return toolError("Proposal not found.");
                }

                return toolResult({
                    success: true,
                    proposal: formatProposal(result.rows[0])
                });
            } catch (error) {
                console.error(error);
                return toolError("Could not update proposal.");
            }
        }
    );

    server.registerTool(
        "update_proposal_status",
        {
            description: "Change a proposal status.",
            inputSchema: {
                id: z.string().uuid(),
                status: z.enum(["Draft", "Sent", "Accepted", "Rejected", "Changes Requested"])
            }
        },
        async ({ id, status }) => {
            try {
                const result = await pool.query(
                    `UPDATE proposals
                     SET status = $1, updated_at = NOW()
                     WHERE id = $2
                     RETURNING *`,
                    [status, id]
                );

                if (!result.rows.length) {
                    return toolError("Proposal not found.");
                }

                return toolResult({
                    success: true,
                    message: `Proposal status changed to ${status}.`,
                    proposal: formatProposal(result.rows[0])
                });
            } catch (error) {
                console.error(error);
                return toolError("Could not update proposal status.");
            }
        }
    );

    server.registerTool(
        "get_proposal_summary",
        {
            description: "Summarise proposal counts and values, optionally filtered by dates.",
            inputSchema: {
                fromDate: z.string().optional(),
                toDate: z.string().optional()
            }
        },
        async ({ fromDate, toDate }) => {
            try {
                const values = [];
                const conditions = [];

                if (fromDate) {
                    values.push(fromDate);
                    conditions.push(`created_at >= $${values.length}::date`);
                }

                if (toDate) {
                    values.push(toDate);
                    conditions.push(`created_at < ($${values.length}::date + INTERVAL '1 day')`);
                }

                const where = conditions.length
                    ? `WHERE ${conditions.join(" AND ")}`
                    : "";

                const result = await pool.query(
                    `SELECT
                        COUNT(*)::int AS total,
                        COUNT(*) FILTER (WHERE status = 'Draft')::int AS draft,
                        COUNT(*) FILTER (WHERE status = 'Sent')::int AS sent,
                        COUNT(*) FILTER (WHERE status = 'Accepted')::int AS accepted,
                        COUNT(*) FILTER (WHERE status = 'Rejected')::int AS rejected,
                        COALESCE(SUM(amount), 0)::numeric AS total_value,
                        COALESCE(SUM(amount) FILTER (WHERE status = 'Accepted'), 0)::numeric AS accepted_value
                     FROM proposals ${where}`,
                    values
                );

                const row = result.rows[0];

                return toolResult({
                    totalProposals: row.total,
                    draft: row.draft,
                    sent: row.sent,
                    accepted: row.accepted,
                    rejected: row.rejected,
                    totalProposalValue: Number(row.total_value),
                    acceptedProposalValue: Number(row.accepted_value)
                });
            } catch (error) {
                console.error(error);
                return toolError("Could not generate proposal summary.");
            }
        }
    );

    server.registerTool(
        "create_client",
        {
            description: "Add a client to DealDesk.",
            inputSchema: {
                name: z.string().min(1).max(120),
                email: z.string().email().optional(),
                company: z.string().max(180).optional(),
                phone: z.string().max(40).optional(),
                notes: z.string().max(5000).optional()
            }
        },
        async (data) => {
            try {
                const result = await pool.query(
                    `INSERT INTO clients
                        (id, name, email, company, phone, notes)
                     VALUES ($1, $2, $3, $4, $5, $6)
                     RETURNING *`,
                    [
                        randomUUID(),
                        data.name,
                        data.email || null,
                        data.company || null,
                        data.phone || null,
                        data.notes || null
                    ]
                );

                const c = result.rows[0];

                return toolResult({
                    success: true,
                    client: {
                        id: c.id,
                        name: c.name,
                        email: c.email || "",
                        company: c.company || "",
                        phone: c.phone || "",
                        notes: c.notes || ""
                    }
                });
            } catch (error) {
                console.error(error);
                return toolError("Could not create client.");
            }
        }
    );

    server.registerTool(
        "send_proposal",
        {
            description: "Email a saved proposal to its client and return the customer-facing link. Only call this tool when the user explicitly asks to send the proposal.",
            inputSchema: {
                proposalId: z.string().uuid()
            }
        },
        async ({ proposalId }) => {
            try {
                const result = await sendProposalById(proposalId);

                return toolResult({
                    success: true,
                    message: `Proposal emailed to ${result.sentTo}.`,
                    proposal: result.proposal,
                    link: result.link
                });
            } catch (error) {
                console.error(error);
                return toolError(error.message || "Could not send proposal.");
            }
        }
    );

    server.registerTool(
        "get_clients",
        {
            description: "List DealDesk clients and their proposal counts.",
            inputSchema: {
                search: z.string().optional()
            }
        },
        async ({ search }) => {
            try {
                const values = [];
                let where = "";

                if (search) {
                    values.push(`%${search}%`);
                    where = `WHERE c.name ILIKE $1
                             OR c.email ILIKE $1
                             OR c.company ILIKE $1`;
                }

                const result = await pool.query(
                    `SELECT c.*, COUNT(p.id)::int AS proposal_count
                     FROM clients c
                     LEFT JOIN proposals p
                       ON LOWER(TRIM(p.client_name)) = LOWER(TRIM(c.name))
                       AND COALESCE(LOWER(TRIM(p.client_email)), '') =
                           COALESCE(LOWER(TRIM(c.email)), '')
                     ${where}
                     GROUP BY c.id
                     ORDER BY c.created_at DESC`,
                    values
                );

                return toolResult({
                    count: result.rows.length,
                    clients: result.rows.map(c => ({
                        id: c.id,
                        name: c.name,
                        email: c.email || "",
                        company: c.company || "",
                        phone: c.phone || "",
                        proposalCount: c.proposal_count
                    }))
                });
            } catch (error) {
                console.error(error);
                return toolError("Could not retrieve clients.");
            }
        }
    );

    return server;
}

// MCP ENDPOINT

app.all("/mcp", async (req, res) => {
    let transport;

    try {
        const server = createDealDeskMcpServer();

        transport = new StreamableHTTPServerTransport({
            sessionIdGenerator: undefined
        });

        await server.connect(transport);
        await transport.handleRequest(req, res, req.body);
    } catch (error) {
        console.error("MCP error:", error);

        if (!res.headersSent) {
            res.status(500).json({
                error: "MCP request failed."
            });
        }
    } finally {
        if (transport) {
            await transport.close().catch(() => { });
        }
    }
});

// ERROR HANDLING AND STARTUP

app.use((err, req, res, next) => {
    console.error(err);

    if (res.headersSent) {
        return next(err);
    }

    res.status(500).json({ error: "Internal server error." });
});

async function startServer() {
    try {
        await initializeDatabase();

        app.listen(PORT, () => {
            console.log(`DealDesk running at http://localhost:${PORT}`);
            console.log(`MCP endpoint: http://localhost:${PORT}/mcp`);
        });
    } catch (error) {
        console.error("Server startup failed:", error);
        process.exit(1);
    }
}

startServer();