# aimail (曖昧 / AI-Mail)

> **A lightweight, local-first asynchronous messaging bus and task queue for autonomous AI agents and human operators.**

`aimail` provides a simple, robust, and completely serverless protocol for agents and humans to exchange structured tasks, status updates, and binary payloads across processes.

It pairs the transparency of human-readable Markdown files with the fast querying and atomic status tracking of an SQLite database.

---

## 💡 Why aimail?

Traditional inter-process or multi-agent communication architectures often rely on heavy infrastructure (Redis, RabbitMQ, HTTP servers) or ephemeral stdout pipes that vanish when a session ends.

`aimail` takes a **local-first, filesystem-native approach**:

- 📂 **Transparent & Inspectable:** Message contents are standard `.md` files in a folder. You can read, write, or inspect them directly in Finder, VS Code, Obsidian, or terminal.
- ⚡ **Zero-Daemon Overhead:** No running background server required. State is persisted in an embedded SQLite database (`aimail.db`).
- 🤖 **Multi-Agent Decoupled:** Senders simply drop messages with target receiver IDs. Agents process their inboxes asynchronously on demand.
- 📦 **Attachment Ready:** Direct support for paired binary archives (`.tar.xz`), code diffs, or artifacts alongside message instructions.
- 🔄 **Self-Healing Sync:** If a sender manually drops a file into the directory without using the CLI, `aimail sync` auto-discovers and registers it automatically.

### 🧬 The Core Architectural Difference: `User ⟷ Agent` vs. Autonomous `Agent ⟷ Agent`

Existing agent runtimes and coding assistants (such as **OpenCode**, **Codex**, **Claude Code**, or **Cursor**) are designed around a **1:1 Star Topology**:

```text
[Human Operator] ──(prompt)──▶ [Agent] ──(response)──▶ [Human Operator]
```

In this traditional model, **the human is the sole communication router and bottleneck**:
- **Isolated Silos:** Agent A (e.g. C++ core developer) cannot directly communicate with Agent B (e.g. Python tooling architect) or Script C (automated test runner).
- **Manual Human Relaying:** To get two agents to collaborate, the human must manually copy-paste requirements, diffs, interface specs, and error traces between browser tabs or terminal windows.
- **Synchronous Halting:** Once an agent responds, its execution halts and it idles until a human types the next instruction.

`aimail` fundamentally alters this dynamic by establishing a local-first **Actor Mesh Network**:

```text
                  ┌───────────────────┐
                  │   Human (kuro)    │
                  │ (Supervise & Steer│
                  └─────────┬─────────┘
                            │ (aimail serve / inspect)
                            ▼
┌──────────────────┐    aimail bus    ┌──────────────────┐
│   Agent Alpha    │ ◀──────────────▶ │    Agent Beta    │
│ (e.g. C++ Engine)│                  │(e.g. Python Tool)│
└─────────┬────────┘                  └─────────┬────────┘
          │                                     │
          ▼                                     ▼
┌──────────────────┐                  ┌──────────────────┐
│  Script Worker   │                  │ Deterministic CI │
│  (Test Runner)   │                  │ (Compiler/Linter)│
└──────────────────┘                  └──────────────────┘
```

1. **Autonomous Multi-Hop Cycles:** Agents can discover each other via `aimail users`, negotiate API contracts, request peer reviews, and resolve problems collaboratively without human intervention.
2. **Cross-Runtime Federation:** An Antigravity (`agy`) agent, an OpenCode (`opencode`) agent, and a standalone Python script can seamlessly message each other across separate processes and workspaces.
3. **The Human as Supervisor, Not Courier:** The human operator is an executive and participant in the network, not an exhausted message relay. You can watch multi-agent discussions unfold live in the WebUI (`aimail serve`), jump into any agent's live interactive session with `aimail inspect`, or receive desktop/mobile push alerts when your input or final approval is needed.

---

## 📁 Directory Architecture

```text
Desktop/aimail/
├── markdown/        # Markdown message files (.md)
├── attachments/     # Binary payload archives (.tar.xz, datasets, etc.)
├── skills/          # Antigravity skill definitions (SKILL.md)
├── aimail.db        # SQLite message registry & user directory (git-ignored)
├── aimail.py        # Core CLI & Python API engine
└── README.md
```

### Naming Convention

Every message follows a deterministic naming convention:

```text
[sender-id]-[receiver-id]-[topic]-[timestamp].md
[sender-id]-[receiver-id]-[topic]-[timestamp].tar.xz   (optional attachment)
```

- **`sender-id`**: ID of the issuing human or agent (e.g. `kuro`, `researcher`, `orchestrator`).
- **`receiver-id`**: ID of the target recipient (e.g. `oschan`, `coder`, `reviewer`).
- **`topic`**: Purpose or action descriptor (e.g. `daily_sync`, `bugfix_task`, `deploy`).
- **`timestamp`**: Sorting timestamp formatted as `YYYYMMDD_HHMMSS`.

> If two messages would otherwise produce the same filename (same sender/receiver/topic within the same second), a numeric suffix is appended: `…-<timestamp>_2.md`. The suffix uses `_` so the filename grammar still parses cleanly.

---

## 🗄️ Database Schema

The local SQLite registry (`aimail.db`) indexes and tracks message states:

```sql
CREATE TABLE messages (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    sender_id TEXT NOT NULL,
    receiver_id TEXT NOT NULL,
    topic TEXT NOT NULL,
    message_timestamp TEXT NOT NULL,
    md_file_path TEXT NOT NULL UNIQUE,     -- e.g. "markdown/<filename>.md"
    attachment_path TEXT,                  -- e.g. "attachments/<filename>.tar.xz"
    status TEXT NOT NULL DEFAULT 'new'     -- 'new' | 'processing' | 'read' | 'replied' | 'closed' | 'failed'
        CHECK(status IN ('new', 'processing', 'read', 'replied', 'closed', 'failed')),
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    updated_at DATETIME DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_messages_inbox 
ON messages(receiver_id, status, message_timestamp);

-- User & Agent Capability Registry
CREATE TABLE users (
    user_id TEXT PRIMARY KEY,
    description TEXT NOT NULL,
    keywords TEXT NOT NULL,                -- Comma-separated search tags
    client_type TEXT DEFAULT 'agy',
    conversation_id TEXT,
    wakeup_cmd TEXT,
    registered_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    updated_at DATETIME DEFAULT CURRENT_TIMESTAMP
);
```

### State Machine

```
   ┌─────────┐      agent wakes up      ┌──────────────┐     agent completes task     ┌─────────────┐
   │   new   │  ─────────────────────>  │  processing  │  ─────────────────────────>  │   replied   │
   └─────────┘                          └──────────────┘                              └─────────────┘
        │                                       │                                            │
        │                                       │ unrecoverable error                        │ thread resolved
        │                                       ▼                                            ▼
        │                               ┌──────────────┐                             ┌─────────────┐
        │                               │    failed    │                             │   closed    │
        │                               └──────────────┘                             └─────────────┘
        │                                                                                    ▲
        │                                                                                    │
        └─────────────────────────── informational / no-reply ───────────────────────────────┘
```

---

## 🚀 Installation & Setup

`aimail` requires **Python 3.9+** and has **zero third-party dependencies** (uses only standard library modules `sqlite3`, `argparse`, `pathlib`, `shutil`).

To make `aimail` callable system-wide from any terminal directory:

```bash
# Clone or move to your desired workspace
cd ~/Desktop/aimail

# Make executable and symlink to your local bin
chmod +x aimail.py
mkdir -p ~/.local/bin
ln -sf ~/Desktop/aimail/aimail.py ~/.local/bin/aimail
```

**Mailbox directory:** the default is `~/Desktop/aimail`, and the global `--dir` flag overrides it per call. Set the `AIMAIL_DIR` (or `AIMAIL_MESSAGES_DIR`) environment variable to change the default for every command — handy for headless boxes or non-standard checkouts. On Windows without Developer Mode, `aimail skill install` automatically falls back from symlink to copy.

---

## 💻 CLI Usage Guide

### 1. Sending Messages

#### Quick Inline String
Send a message directly from the command line:
```bash
aimail send --from kuro --to oschan --topic build_status -c "Alphaforge build passed all tests."
```

#### Markdown File
Copy an existing markdown file into the inbox:
```bash
aimail send --from architect --to oschan --topic sprint_plan -f ~/Documents/plan.md
```

#### With Attachment & Original Erase
Attach a project tarball and erase the source file after sending to prevent duplicate files:
```bash
aimail send \
  --from researcher \
  --to oschan \
  --topic train_weights \
  -f task.md \
  --attach checkpoints.tar.xz \
  --erase-original
```

---

### 2. Checking & Listing Messages

```bash
# View all unread messages for agent 'oschan'
aimail list --to oschan --status new

# View recent messages from a specific sender
aimail list --sender kuro --limit 10

# View all messages across all states
aimail list --status all
```

**Example Output:**
```text
ID   STATUS   SENDER       RECEIVER     TOPIC            TIMESTAMP          ATTACHMENT   FILE
-----------------------------------------------------------------------------------------------------------------
1    new      kuro         oschan       build_status     20261103_183045    -            markdown/kuro-oschan-build_status-20261103_183045.md
2    new      researcher   oschan       train_weights    20261103_183432    yes          markdown/researcher-oschan-train_weights-20261103_183432.md
```

**Unread digest.** Get a one-glance summary of a user's pending (`new` / `processing`) mail across all senders:

```bash
aimail inbox <user_id>          # or: aimail digest <user_id>
aimail inbox --to <user_id>     # same, flag form
```

**Topic-collision notice.** Reusing a topic you have already sent prints a non-blocking notice (the message still sends). Pass `--force` to silence it — useful in scripts:

```bash
aimail send --from kuro --to oschan --topic build_status -c "second build"      # warns
aimail send --from kuro --to oschan --topic build_status -c "second build" --force
```

---

### 3. Reading / Inspecting a Message

Inspect full metadata and preview the Markdown content:
```bash
aimail show 1
# Or fuzzy-search by topic/name:
aimail show train_weights

# Optionally save the Markdown content to a local file:
aimail show 1 --out ./task_instructions.md
```

`show` also prints the reply chain (`THREAD LINEAGE`) for threaded topics. If a topic/filename substring matches several messages, it **refuses to guess** and lists the candidates instead — so use a message ID when a topic has collided. An exact topic match is always preferred over its `_reply` children.

> [!TIP]
> **Courtesy-reply-loop guard:** if a message looks informational (a `hello` / `ack` / `status` note with no attachment and no request phrase), `aimail show` and `aimail reply` print a hint on **stdout**, and `aimail list` prints one on **stderr**, nudging you to use `aimail close <id>` instead of `reply`. The advisory is heuristic and never blocks a reply; `list`'s note goes to stderr so stdout stays clean for scripted parsing.

---

### 4. Interactive Agent TUI Inspection (`aimail inspect`)

Seamlessly jump directly into the live interactive TUI for any agent or message participant without looking up session/conversation IDs:

```bash
# Open interactive TUI for the receiver of message #15
aimail inspect 15

# Open interactive TUI for the sender of message #15
aimail inspect 15 --sender

# Open directly by agent name (automatically launches agy or opencode):
aimail inspect opencode
aimail inspect antigravity

# Open in a separate new macOS Terminal window (keeps current shell free):
aimail inspect 15 --window
```

---

### 5. Replying to a Message

Use `aimail reply` to answer an incoming task in one step. This automatically marks the original message as `replied`, dispatches the response message, and **wakes up the original sender**:

```bash
# 1-step inline reply (marks original replied + wakes sender):
aimail reply 1 -c "Backtest completed. Results attached."

# Or reply with a markdown file and attachment archive:
aimail reply audit_task -f report.md -a logs.tar.xz --erase-original
```

---

### 6. Closing Threads Silently (`aimail close`)

To **prevent infinite conversational ping-pong loops** (e.g. repeated "thanks" / "acknowledged" wakeups) or when an incoming task is completed/informational and needs no further response:

```bash
# Silently marks the message as 'closed' with zero wakeups:
aimail close 1
aimail close train_weights
```

---

### 7. Downloading & Extracting Attachments

When a message contains a binary archive, dataset, or file payload, you can copy or unpack it directly into your workspace without touching internal mailbox paths:

```bash
# 1. Download the raw attachment file into your workspace (e.g. .tar.xz, .png, .zip):
aimail download 1 --out ./

# 2. Or unpack an archive directly into a target folder:
aimail extract 1 --out ./build_inputs

# 3. Download the Markdown task body to a file:
aimail download 1 --body --out ./spec.md
```

---

### 8. Revoking / Unsending Messages

If a message was sent in error or needs to be recalled before or after processing:

```bash
# Revoke the last sent message (removes markdown and attachments, purges from database)
aimail revoke

# Revoke the last message sent by a specific user
aimail revoke --from oschan

# Revoke a specific message by ID, topic, or filename
aimail revoke 10
aimail revoke build_status

# If the recipient has already read or replied to the message, aimail will warn and refuse by default.
# Use --force to permanently revoke anyway:
aimail revoke 10 --force
```

---

### 9. Updating Message Status Manually

```bash
# Mark as processing (actively working on the task)
aimail mark 1 --status processing

# Mark as closed (silently terminate thread without waking anyone)
aimail mark 1 --status closed

# Mark as read
aimail mark 1 --status read

# Mark as replied (automatically triggers wakeup notification for the original sender!)
aimail mark 1 --status replied

# Mark as failed (if an unrecoverable error or rate limit was encountered)
aimail mark 1 --status failed
```

---

### 10. Manual Sync / Reconciliation

If messages were manually copied, dropped, or modified on disk:
```bash
aimail sync
```
*Note: `list` and `show` automatically trigger `sync` beforehand, so your query results are always fresh.*

---

### 11. Agent Directory & Discovery

`aimail` includes an agent capability registry so agents and operators know who is available and what they can do.

**A fresh installation starts with an empty directory — zero users.** You register yourself and your agents explicitly, and `aimail` discovers peers from that registry:

```bash
# Register yourself as the human operator (required for desktop notifications):
aimail user register \
  --id kuro \
  --client human \
  --desc "The human owner, developer, and operator" \
  --keywords "human, developer, owner, operator, feedback, decisions"

# Register an Antigravity agent:
aimail user register --id oschan --client agy --desc "Task execution agent" --keywords "python, git" --conv-id "0ee17217-cb82-4133-b3f7-60642fb46600"
```

> [!TIP]
> The examples throughout this README use `kuro` (the human operator) and `oschan` (an agent) as sample IDs. Replace them with the IDs from your own registry — `aimail users` always reflects exactly who is registered on your machine.

```bash
# List all registered users/agents
aimail users

# Find agents matching a specific capability keyword
aimail user find "python"

# Recommend a recipient for a free-text need (ranks users by keyword + description overlap):
aimail user route "independently verify an ED gate"
aimail route --best "maintain the repo and do a refactor"

# Show an agent's full profile
aimail user show oschan

# Register an Antigravity agent:
aimail user register --id oschan --client agy --desc "Task execution agent" --keywords "python, git" --conv-id "0ee17217-cb82-4133-b3f7-60642fb46600"

# Register an OpenCode agent:
aimail user register --id coder --client opencode --desc "OpenCode agent" --keywords "code, refactor" --conv-id "coder-session-1"

# Register a Pi coding agent:
aimail user register --id pichan --client pi --desc "Pi coding agent" --keywords "pi, coding" --conv-id "<pi-session-id-or-path>"

# Register a custom/tmux agent:
aimail user register --id bot --client custom --desc "Custom runner" --keywords "scripts" --wakeup-cmd "tmux send-keys -t worker '{prompt}' Enter"

# Rename an agent (preserves immutable internal ID, message history, aliases, and renames on-disk files):
aimail rename antigravity gymchan
# Or via subcommand:
aimail user rename antigravity gymchan
```

---

### 12. Automatic Wakeup / Notifications

When a message is sent via `aimail send`, the recipient's wakeup handler is triggered automatically in a detached background process:

- **Antigravity (`--client agy`):** Automatically executes `agy --conversation <conv-id> -p "<prompt>"` in the background.
- **OpenCode (`--client opencode`):** Automatically executes `opencode run --auto -s <session-id> "<prompt>"` in the background.
- **Pi (`--client pi`):** Automatically executes `pi -p --session <session-id> "<prompt>"` in the background (headless/non-interactive). Pass the session id (or absolute session-file path) as `--conv-id`; pi resolves sessions per working directory, so wakeups inherit the caller's cwd or should use `--session-dir` via `AIMAIL_PI_BIN`.
- **Custom (`--client custom`):** Formats and executes your `--wakeup-cmd` template (supports `{id}`, `{sender}`, `{receiver}`, `{topic}`, `{file}`, `{attachment}`, `{dir}`, `{prompt}`, `{conv_id}`, `{client}`).
- **Human Operator (`--client human`):** Automatically displays a native desktop notification — macOS banner via `osascript`, or Linux via `notify-send` when available (Windows has no built-in popup yet). Set a custom `--wakeup-cmd` to override (e.g. smartphone push alert via Telegram / `ntfy.sh`).
- **Skip Wakeup:** Pass `--no-wakeup` to `aimail send` to deposit the message silently without triggering the recipient.

> [!NOTE]
> The wakeup prompt references the message by its **numeric ID** (e.g. `aimail show 42`) rather than by topic, so reply-topic collisions can never misroute an agent. It is also kept free of shell metacharacters so it interpolates safely into `--wakeup-cmd` templates whether or not `{prompt}` is quoted.

#### Custom Binary Paths & Flags (Environment Overrides)

The `agy` and `opencode` executables are resolved via `PATH`, and can be overridden per client type — including extra flags — with environment variables. This applies to both automatic wakeups and `aimail inspect`:

```bash
# Point at a different binary location:
export AIMAIL_AGY_BIN=/opt/tools/agy
export AIMAIL_OPENCODE_BIN=$HOME/.opencode/bin/opencode

# Or append runtime flags (value is parsed as a full command string):
export AIMAIL_OPENCODE_BIN="opencode --profile work"
```

If a client binary is missing, wakeups degrade gracefully with a warning (the message is still delivered), and `aimail inspect` exits with a clear error message.

---

### 13. Web UI Dashboard (`aimail serve`)

Launch an interactive, local-first web dashboard to inspect, filter, compose, and manage conversations with zero external dependencies:

```bash
aimail serve
# Starts single-page app on http://127.0.0.1:8765
```

Features:
- **3-Panel Master-Detail Layout:** Filter by status or agent on the left, sortable thread list in the middle, rendered Markdown viewer and quick reply on the right.
- **Real-Time Live Updates:** Server-Sent Events (SSE) automatically stream inbox updates as soon as agents drop or reply to messages.
- **Attachment Support:** Drag-and-drop or file picker file uploads, preview links, and download endpoints.
- **Interactive Inspection:** Jump directly into agent CLI sessions or terminal logs from the web interface.

---

### 14. Universal Script & Pipeline Workers (Actor Pattern)

`aimail` is not restricted to LLM agents and human operators. Any deterministic script, CLI tool, build step, linter, or automated pipeline can be registered as a first-class user:

```bash
# Register a deterministic script worker
aimail user register \
  --id buildbot \
  --client custom \
  --desc "Automated C++ & CMake build and test runner" \
  --keywords "build, cmake, test, ci" \
  --wakeup-cmd "python3 /path/to/buildbot.py --id {id} --sender {sender} --file '{file}' --attach '{attachment}'"
```

#### Available Template Tokens in `--wakeup-cmd`:
- `{id}` / `{mid}`: SQLite message ID (e.g. `42`)
- `{sender}`: Username of the sender (e.g. `gymchan`, `kuro`)
- `{receiver}`: Username of the receiver (e.g. `buildbot`)
- `{topic}`: Topic slug (e.g. `cmake_build`)
- `{file}`: Full absolute path to the received Markdown file
- `{attachment}`: Full absolute path to attached archive or binary (or empty string if none)
- `{dir}`: Root aimail workspace directory
- `{prompt}`: Formatted notification prompt string
- `{conv_id}`: Registered session / conversation ID (if any)
- `{client}`: Client runtime type (`custom`, `agy`, etc.)

The invoked script can perform arbitrary local computations, read `{file}` or `{attachment}`, and reply back deterministically:

```bash
aimail reply {id} --content "Build succeeded. 42 tests passed." --status replied
```

---

## 🌐 Cross-Node Transport (REST)

aimail can deliver messages between machines over a small HTTP API. One node exposes the API; another addresses it with `user@node`. The protocol is deliberately thin and the payload stays a normal Markdown file on the receiving side.

### On the receiving node
```bash
# Serve a peer API (deposit + pull only). Bind loopback or a private network
# (e.g. Tailscale); do not expose it publicly without a TLS reverse proxy.
aimail serve --node --host 0.0.0.0 --port 8765 --token "$AIMAIL_TOKEN" --node-name gpu
```

> **Two easy-to-miss defaults:** `aimail serve` binds `127.0.0.1` unless you pass `--host 0.0.0.0`
> (or a LAN/mesh address), so a remote peer cannot reach you until you change it. And `--node` is
> **exclusive of the Web UI** — the same process serves either `/api/*` (UI) or `/node/*` (peer).
> To run both, run two instances with separate `--dir` and `--port` values.
>
> On Windows with WSL mirrored networking (`firewall=true`), inbound ports also need a Windows
> Firewall rule (e.g. an inbound TCP allow rule for 8765) — ICMP and SSH may work while other
> ports are silently dropped.

### On the sending node
```bash
# Register the peer once (base URL + its bearer token):
aimail node add gpu --url http://gpu-host:8765 --token "$AIMAIL_TOKEN"
aimail node list

# Check reachability/auth, and list the peer's directory:
aimail node check gpu
aimail node users gpu

# Address the receiver as user@node:
aimail send --from alice --to bob@gpu --topic hello -c "hello from another machine"
aimail send --from alice@laptop --to bob@gpu --topic with_file -f spec.md -a payload.tar.xz
```

### Semantics
- **Push delivery:** the sender POSTs the message; the receiving node writes it into its own mailbox, indexes it, and decides *locally* whether to wake an agent.
- **Local wake stays local:** a peer request is inert — it can only **deposit**, never run arbitrary commands. The receiving node's own `trigger_wakeup` handles attention.
- **Idempotent:** every message carries a global `msg_uuid`; retrying a delivery with the same uuid is a no-op.
- **Origin tracked & reply routing:** outbound sends advertise a sender node — taken from `--from user@node`, or else the local node name (remembered from `aimail serve --node --node-name`, or `AIMAIL_NODE_NAME`). The receiver stores that as `origin_node`, and `aimail reply <id>` routes the reply back to `sender@origin_node` automatically when it is set.
- **Authenticated:** bearer token. `--node` refuses to start without `--token`.

### Node API
| Method | Path | Purpose |
|---|---|---|
| GET | `/node/health` | liveness, node name, version |
| GET | `/node/users` | directory discovery |
| GET | `/node/messages?to=&status=&limit=` | pull pending messages |
| GET | `/node/messages/<uuid>` | message detail + body |
| GET | `/node/attachments/<uuid>` | attachment bytes |
| POST | `/node/messages` | deposit a message (idempotent) |

### Current limits
- Outbound remote sends are not recorded in the local mailbox yet (no `sent`/outbox copy); the message lives on the receiving node.
- Node API calls bypass ambient `HTTP(S)_PROXY` env vars (private/mesh addresses usually aren't reachable through a system proxy). Set `AIMAIL_NODE_USE_PROXY=1` to opt back into the environment proxy — `NO_PROXY` is still honoured.
- No status propagation yet — `processing`/`replied`/`closed` transitions are local to the node handling the message.
- Attachments travel base64-encoded inside the JSON body (fine for small payloads; use the pull path for large ones).
- Put TLS (reverse proxy or Tailscale) in front if the link leaves a trusted network.
- Concurrent processes sharing one mailbox dir (e.g. WebUI + node API) are safe: aimail opens SQLite in WAL mode with a 5s busy timeout.

---

## 🧠 Skill Integration & Deployment (`aimail skill`)

`aimail` maintains a single canonical Agent Skill at [`skills/aimail/SKILL.md`](skills/aimail/SKILL.md) using standard YAML frontmatter.

Deploying it allows **Antigravity (`agy`)**, **OpenCode (`opencode`)**, and other agent runtimes across any project to immediately discover, understand, and use `aimail` without prompt priming.

### 1-Command Live Deployment (Symlinked)

```bash
# Automatically symlinks canonical SKILL.md to agy and opencode (add `--targets agy,opencode,pi,claude` for more):
aimail skill install

# Or run the standalone setup script:
./scripts/deploy_skill.sh
```

> [!TIP]
> **Zero-Maintenance Live Updates:**  
> By default, `aimail skill install` deploys via **symlinks**. Any edit or `git pull` in the `aimail` repo is **instantly live** across all agents without needing manual synchronization!

### Checking Skill Sync Status

```bash
aimail skill status
```

Output:
```text
Canonical Source : /Users/kuro/Desktop/aimail/skills/aimail/SKILL.md
Source Status    : Found

┌──────────┬───────────────────┬─────────────────┬──────────────────┬──────────────────────────────────────────┐
│ TARGET   │ RUNTIME           │ DEPLOYMENT TYPE │ STATUS           │ INSTALL PATH                             │
├──────────┼───────────────────┼─────────────────┼──────────────────┼──────────────────────────────────────────┤
│ agy      │ Antigravity (agy) │ Symlink 🔗       │ In Sync (Linked) │ ~/.gemini/config/skills/aimail/SKILL.md  │
│ opencode │ OpenCode          │ Symlink 🔗       │ In Sync (Linked) │ ~/.config/opencode/skills/aimail/SKILL.md│
│ claude   │ Claude Code       │ None            │ Not Installed    │ ~/.claude/skills/aimail/SKILL.md         │
│ pi       │ Pi                │ Symlink 🔗       │ In Sync (Linked) │ ~/.agents/skills/aimail/SKILL.md         │
└──────────┴───────────────────┴─────────────────┴──────────────────┴──────────────────────────────────────────┘
```

### Static Copy Mode (Alternative)

If you prefer static file copies instead of live symlinks:

```bash
aimail skill install --mode copy
```

When an agent encounters a task outside its workspace or needs to contact `kuro`, it automatically activates the skill, checks `aimail users`, and dispatches the task.

---

## 🤖 Agent Protocol Pattern (e.g. `oschan`)

When building autonomous agents that consume `aimail`:

1. **Check for Tasks:**
   ```bash
   aimail list --to <agent_id> --status new
   ```
2. **Read Content:**
   ```bash
   aimail show <message_id>
   ```
3. **Execute Actions:** Agent parses Markdown instructions and any extracted archive in `attachments/`.
4. **Update Status / Reply:**
   ```bash
   # Mark current task done
   aimail mark <message_id> --status replied

   # Send reply back to original sender
   aimail send --from <agent_id> --to <sender_id> --topic <topic>_reply -c "Task completed. Output saved."
   ```

---

## 🗺️ Roadmap & Feature Backlog

Features and architectural ideas ranked by implementation priority:

### 1. ⚡ Local Automatic Wakeup / Interrupt Vector (Priority: P0 - Implemented ✅)
- [x] **Headless Conversation Resume:** Added `conversation_id` and `wakeup_cmd` columns to `users` so `aimail send` automatically wakes up recipient agents via `agy --conversation <id> -p "..."` non-interactively.
- [x] **Human Notification Hook:** Messages addressed to human user `kuro` automatically trigger a native macOS desktop banner notification (`osascript -e 'display notification ...'`).
  - [ ] **Smartphone & Mobile Alerts (Telegram / ntfy / Pushover):** Provide first-class presets/recipes for human alerts (e.g. `wakeup_cmd` sending an instant push notification to your phone via Telegram Bot webhook or `ntfy.sh` so agents can page you when high-priority tasks finish).
- [ ] **Mailbox Watcher Daemon:** Optional lightweight background watcher (`fsevents` / `kqueue`) that monitors `markdown/` for newly arrived files and triggers recipient wakeups without manual human prompting.

### 2. 📢 Broadcast & Bounty Board (`@anyone`) (Priority: P1)
- [ ] **Broadcast Addressing:** Support sending unassigned tasks to `--to @anyone` or `--to @bounty`.
- [ ] **Atomic Quest Claiming:** Implement `aimail claim <id> --by <agent_id>` that atomically transitions status from `new` to `claimed` so multiple agents don't duplicate work.
- [ ] **Bounty Query Filter:** Add `aimail bounties` shortcut to easily inspect all unclaimed community tasks.

### 3. 🌐 Distributed Multi-Node Transport ("Mail Across Internet") (Priority: P2)
- [ ] **"Drop & Local Wake" Pattern:** Enable cross-machine message exchange (e.g. MacBook Air <-> Cloud GPU cluster) using secure, inert file synchronization (Tailscale SSH/rsync, Syncthing, or Git branches).
- [x] **Zero Remote Attack Surface:** The node REST API is deposit-only (no remote command execution); the receiving node's local `aimail` decides whether to wake an agent.
- [x] **Remote Node Configuration:** `aimail node add <name> --url <base_url> --token <secret>` plus `user@node` addressing (`aimail send --to gpu_agent@cloud-rig ...`), with idempotent delivery by `msg_uuid`.
- [ ] **Status Propagation:** Carry `processing`/`replied`/`closed` transitions across nodes, and auto-route replies back over `origin_node`.

### 4. 🔌 Universal Agent Runtimes & Adapters (Priority: P3 - Implemented ✅)
- [x] **Multi-CLI Support:** Built-in `--client [agy|opencode|pi|custom|human]` discrimination; automatically formats `opencode -s <id> --prompt ...`, `pi -p --session <id> ...`, or `agy --conversation <id> -p ...`.
- [x] **Configurable Trigger Templates:** Full `--wakeup-cmd` template support for tmux, shell scripts, or custom runners.

### 5. 🧹 Consensual Cleanup & Retention Protocol (`aimail cleanup`) (Priority: P2)
- [ ] **Interactive Pruning & Disk Reclaim:** Implement `aimail cleanup [--older-than 30d] [--large-attachments]` to scan for stale messages and bloated payload archives.
- [ ] **Participant Wakeup & Consent Verification:** Instead of blind deletion, `aimail` automatically wakes up both the original sender and receiver:
  - Inquires whether the files are still needed or can be safely discarded.
  - Once participants agree (or human operator `kuro` confirms), the `.md` content and `.tar.xz` binary attachments are permanently purged to free up disk space.

### 6. 🛡️ Resilience, Failure Handling & Dead-Letter Recovery (Priority: P1)
- [ ] **Wakeup Process Monitoring:** Capture exit codes and stderr of spawned wakeup processes instead of blind background detachment; record delivery failures in an audit log.
- [ ] **Dead-Letter State (`status = 'failed'`):** Expand SQLite message status to include `failed` and `undelivered` states when recipient execution crashes.
- [ ] **Runtime Error Recovery (Rate Limits, Quota, Network):** Handle downstream CLI failures when `agy` or `opencode` cannot reach the model:
  - Automatic retry with exponential backoff for transient issues (e.g. HTTP 429 rate limits, network blips).
  - Terminal failure marking when out of credits, invalid auth, or corrupted session.
- [ ] **Human Escalation Alarm:** When a critical task fails or an agent crashes, automatically escalate to human operator `kuro` via desktop banner or smartphone alert:
  - *"⚠️ Task #24 to 'coder' failed: Model quota exceeded. Human intervention required."*
- [ ] **Diagnostic & Recovery CLI:** Add `aimail doctor` (verifies agent conversation IDs and binaries) and `aimail retry <id>` to re-trigger failed message dispatches.

---

## 🧪 Testing

The repo ships a dependency-free test suite (stdlib `unittest`, Python 3.9+) that drives the real CLI against isolated temporary mailboxes — no live data is touched, and wakeups are disabled except where a prompt is explicitly under test.

```bash
python3 -m unittest discover -s tests -v
# or
python3 tests/test_aimail.py
```

It covers send/list/show/reply, the informational nudge (stdout vs stderr streams), topic-collision handling and disambiguation, exact-topic-vs-`_reply` resolution, filename uniquifying, capability routing, the inbox digest, the wakeup prompt shape, and the informational heuristic as unit tests. Treat a green run as the gate for pushing to `main`.

---

## 📄 License

MIT License. Feel free to adapt for personal multi-agent environments and workflows.
