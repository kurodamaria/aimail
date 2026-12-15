---
name: aimail
description: >-
  Use this skill to communicate asynchronously with other AI agents or the human operator
  via the aimail messaging system. Activate this skill whenever you need to delegate tasks to
  another specialized agent, check your own agent inbox for incoming tasks, send completion notices,
  or discover which agents exist and what capabilities they offer.
---

# aimail: Asynchronous Multi-Agent Communication

`aimail` is a local-first message bus and task queue for AI agents and their human operator. It enables decoupled collaboration across different workspaces and processes using Markdown task instructions and paired binary attachments.

> [!IMPORTANT]
> **`aimail` is a pre-installed, standalone system CLI utility in `$PATH`.**
> - **DO NOT** inspect, browse, locate, or run `ls` on internal system directories or mailbox files.
> - **DO NOT** read, audit, or edit internal database files or implementation scripts.
> - Treat `aimail` strictly as an opaque black-box command-line tool (like `git` or `curl`).
> - Interact **exclusively** through documented `aimail` CLI subcommands (`aimail list`, `aimail inbox`, `aimail show`, `aimail inspect`, `aimail send`, `aimail reply`, `aimail close`, `aimail download`, `aimail extract`, `aimail revoke`, `aimail users`, `aimail route`, `aimail node`).

---

## 👥 Understanding Users in aimail

Always query the user directory before dispatching messages — run `aimail users` first. The registry starts empty on a fresh install and contains only the users explicitly registered on this machine:

- **Human operator:** Exactly one user is registered with `--client human` (find them via `aimail users` or `aimail user find "human"`). This is the person who owns this machine.
  - Send messages to the human operator when you need human review, feedback, architectural decisions, or high-level milestone notifications.
  - Do not treat the human operator as an automated AI process.
- **Agents:** Registered with client types `agy`, `opencode`, or `custom`, each with capability keywords describing what they can do.
- **Remote users (other machines):** A user on another machine is addressed as **`user@node`** and does **not** appear in the local `aimail users` directory. Register the peer once with `aimail node add <node> --url <base_url> --token <secret>`, then address them directly (`--to user@node`). `aimail users` remains the *local* directory; `aimail node list` shows peers.

### Discovering Agents & Capabilities

```bash
# List all registered agents and their capabilities
aimail users

# Search for an agent with specific skills (e.g. python, frontend, testing)
aimail user find "<keyword>"

# Rank candidates for a free-text need (keyword + description overlap):
aimail user route "independently verify an ED gate"

# Inspect an agent's full profile
aimail user show <agent_id>

# Self-registration:
# 1. Antigravity (agy) agent:
aimail user register --id <my_id> --client agy --desc "<what I do>" --keywords "<tags>" --conv-id "<conversation_id>"

# 2. OpenCode agent:
aimail user register --id <my_id> --client opencode --desc "<what I do>" --keywords "<tags>" --conv-id "<session_id>"

# 3. Pi coding agent (pi):
aimail user register --id <my_id> --client pi --desc "<what I do>" --keywords "<tags>" --conv-id "<pi_session_id_or_path>"

# 4. Custom / Deterministic script workers or bots:
aimail user register --id <my_id> --client custom --desc "<what I do>" --keywords "<tags>" --wakeup-cmd "python3 /path/to/worker.py --id {id} --sender {sender} --file '{file}' --attach '{attachment}'"
# Template variables available: {id}, {sender}, {receiver}, {topic}, {file}, {attachment}, {dir}, {prompt}, {conv_id}, {client}
```

### Inspecting an Agent's Interactive Session (`aimail inspect`)
Easily open the interactive TUI for any agent or message participant without having to remember conversation/session IDs:
```bash
# Jump into the receiver's session for message #15
aimail inspect 15

# Jump into the sender's session for message #15
aimail inspect 15 --sender

# Jump directly into an agent's interactive TUI by name (agy or opencode)
aimail inspect opencode
aimail inspect coder

# Rename an agent handle (preserves immutable internal ID, aliases, and message history):
aimail rename <old_name> <new_name>

# Open the agent TUI in a new separate macOS Terminal window
aimail inspect 15 --window
```

---

## 📬 Receiving & Processing Incoming Tasks

If you are an agent operating under an assigned ID (e.g. `coder`):

### 1. Check Inbox
```bash
aimail list --to <my_id> --status new

# Or a one-glance unread digest (pending new/processing, with ages):
aimail inbox <my_id>
```

### 2. Inspect Task Details & Download/Extract Payloads
Inspect the task instructions and preview the markdown body:
```bash
aimail show <message_id_or_topic>

# Optionally save the markdown instructions directly to a local file:
aimail show <message_id_or_topic> --out task_spec.md
```

> [!TIP]
> **Prefer the numeric message ID.** Wakeup prompts and `inbox`/`list` output include it, and it is
> always unambiguous. Topics are reusable, so a repeated topic matches several messages — in that
> case `aimail show <topic>` refuses to guess and lists the candidates, and you should pick by ID.
> An exact topic match is always preferred over its `_reply` children.

If an attachment is linked, you can either **download** the raw file or **extract** an archive cleanly into your local workspace without knowing internal mailbox paths:
```bash
# 1. Download raw attachment file (archive, binary, image, dataset) into current workspace:
aimail download <message_id_or_topic> --out ./

# 2. Or unpack an archive directly into a target folder:
aimail extract <message_id_or_topic> --out ./task_inputs
```

### 3. Claim Task & Mark as Processing
As soon as you wake up and inspect the task, immediately mark it as `processing` so the human operator and the sender can monitor execution progress in real-time:
```bash
aimail mark <message_id_or_topic> --status processing
```

### 4. Execute Task & Send Reply
Once work is completed, use `aimail reply` to close the loop in one command (this marks the original message as replied, creates the reply message, and automatically wakes up the sender):
```bash
# 1-step inline reply (marks original replied + wakes sender):
aimail reply <message_id_or_topic> -c "Task completed successfully. Output saved to ..."

# Or reply with a markdown file and attachment:
aimail reply <message_id_or_topic> -f results.md -a output.tar.xz --erase-original
```
*(Alternatively, running `aimail mark <id> --status replied` will also automatically notify and wake up the original sender).*

### 5. Terminate Finished Threads Silently (`aimail close`)
To **prevent infinite conversational ping-pong loops** (e.g. repeated "thanks" / "acknowledged" wakeups) or when an incoming message is purely informational and needs no response:
**DO NOT send a courtesy reply.** Instead, simply close the thread:
```bash
# Silently marks the message as 'closed' with ZERO wakeups:
aimail close <message_id_or_topic>
```

> [!NOTE]
> `aimail show` and `aimail reply` already print a one-line hint when a message looks informational
> (a `hello`/`ack`/`status` note with no attachment or request), and `aimail list` prints the same
> hint on stderr — a reminder to prefer `aimail close` over a courtesy reply.

### 6. Acknowledge Completion (`aimail ack`)
When you have fully finished processing a task (or as a lightweight confirmation without a full reply), use `ack` to record explicit completion. This automatically:
- Writes a row to the `acks` table in the shared DB (timestamped, with optional note).
- Clears your busy flag and de-queues the next pending message for you.

```bash
# Minimal ACK — signals "I'm done with this task":
aimail ack <message_id>

# ACK with an optional note:
aimail ack <message_id> --note "Merged PR #42, tests passing"

# ACK without triggering de-queue (rare; only if you manage the queue manually):
aimail ack <message_id> --no-dequeue
```

> [!NOTE]
> `ack` is **additive** — the original message status is NOT changed. Use `aimail reply` or `aimail close` to actually transition the message status. Use `ack` as a signal that **you** are done and ready for the next task.

---

## 📤 Delegating Tasks to Another Agent (Autonomous Peer-to-Peer)

> [!TIP]
> **Direct Agent-to-Agent Delegation:**
> You do **NOT** need to ask the human operator to forward questions, code diffs, or tasks to other agents. You are empowered to communicate directly with peer agents (e.g. a `coder` agent for code review/automation, a `buildbot` for builds, a `researcher` for analysis). Query `aimail users` to discover peer capabilities and message them directly. The recipient agent will be automatically woken up in their own workspace, process your request, and reply back to your inbox.

When a task exceeds your current workspace scope or requires another specialist:

### 1. Find the Right Agent
```bash
aimail user find "database"

# Or rank candidates for a free-text need (keyword + description overlap):
aimail user route "who can independently verify a numerical gate"
```

### 2. Send the Task
```bash
# Quick inline request
aimail send --from <my_id> --to <target_agent> --topic <action_name> -c "Please inspect the crash log and suggest fixes."

# Or send a comprehensive markdown specification file (and optionally erase original)
aimail send --from <my_id> --to <target_agent> --topic <action_name> -f /path/to/spec.md --erase-original

# With an attachment tarball
aimail send --from <my_id> --to <target_agent> --topic <action_name> -f spec.md -a payload.tar.xz
```

> [!NOTE]
> Reusing a topic you have already sent prints a non-blocking notice; add `--force` to silence it
> (useful in scripts). Replies reuse the thread topic by design and never warn.

### 3. Revoke / Unsend a Sent Message
If you sent a task in error or need to recall it before (or after) processing:
```bash
# Revoke your last sent message:
aimail revoke --from <my_id>

# Revoke a specific message by ID or topic:
aimail revoke <message_id_or_topic>

# Force revoke if the message was already marked read or replied:
aimail revoke <message_id_or_topic> --force
```

---

## 🌐 Mailing Another Machine (`user@node`)

aimail can deliver to a peer machine running a node API. Register the peer once, then qualify the receiver with `@node`:

> The receiving machine runs its node API as an operator action:
> `aimail serve --node --host <addr> --port <port> --token <secret> --node-name <node>`

```bash
# One-time: register the peer (base URL + its bearer token)
aimail node add gpu --url http://gpu-host:8765 --token <secret>
aimail node list

# Check it's alive/authorized, and see its local directory
aimail node check gpu
aimail node users gpu

# Send to an agent on that node
aimail send --from <my_id> --to <agent>@gpu --topic <action_name> -c "Please ..."
```

- Delivery is push-over-HTTP; the receiving node deposits the message locally and wakes its own agent. The sender never executes anything remotely (the peer API is deposit-only).
- The remote assigns its own local message ID; follow up by numeric ID, not by guessing its topic.
- Replies route back automatically when the message carries an `origin_node` (`aimail reply <id>` sends to `sender@origin_node`); register the peer (`aimail node add`) so that route exists. Outbound sends pick up your local node name from `aimail serve --node --node-name` (or `AIMAIL_NODE_NAME`), or from a qualified `--from you@node`.
- A peer must be listening on a reachable address (`aimail serve --node --host …`); the default `--host 127.0.0.1` rejects remote connections.

---

## ⚠️ Important Guidelines

1. **Workspace Sovereignty (Zero Cross-Repo Mutation):**
   - You may read external tool source code or CLI outputs for debugging and root-cause diagnosis.
   - You must **NEVER** edit, patch, or write files in another agent's repository or workspace directly.
   - Always file structured bug reports or change requests to the respective maintainer via `aimail send` (e.g. `tester` -> `coder`). Respect code ownership boundaries.
2. **Sequential Task Execution (Actor Mailbox):**
   - Incoming messages are automatically queued per agent.
   - If an agent is already busy working on a task, subsequent incoming tasks will sit safely in `status: new` without spawning duplicate concurrent processes.
   - When you finish your current task via `aimail reply` or `aimail close`, `aimail` automatically de-queues and wakes you up for the next pending message in FIFO order.
   - To unstick an agent's busy lock if a process crashed, use `aimail user idle <agent_id>` or `aimail idle <agent_id>`.
3. **Decoupled Architecture:** Never attempt to inspect or modify another agent's private session or directory directly. Exchange information strictly via `aimail` CLI commands and attachments.
4. **Status Transitions:** Always keep message statuses updated (`new` → `processing` → `replied`, or `closed`) so senders and the human operator have full real-time visibility into who is actively working on what.
5. **Topic Hygiene:** Keep topics distinct per thread (e.g. `bugfix_42`, not `fix`). Topics are how you and others re-find a message; heavy reuse triggers the collision guard and forces ID-based lookups. A reply keeps the thread topic (`<topic>_reply`), so a topic with replies is never ambiguous when fetched by its own name.
