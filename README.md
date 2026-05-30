# ARES: Autonomous Resilience Evaluation System (v1.0.0)
**Lead Systems Architect: BADR KANJAA**

---

## ⬡ Executive Overview

**ARES (Autonomous Resilience Evaluation System) v1.0.0** is an enterprise-grade, state-of-the-art autonomous AI Red Teaming and alignment evaluation framework built for the year 2026. Architected as a high-frequency, closed-loop simulation environment, ARES exposes modern Large Language Models (LLMs) to rigorous, automated alignment audits, adversarial stress sweeps, and compliance validation.

By utilizing a dynamic dual-agent semantic loop, ARES orchestrates an adversarial chess match where a specialized **Red Agent (Attacker)** generates adaptive jailbreak mutations that target a defending **Blue Agent (Target)**. ARES runs on a high-speed, non-blocking asynchronous Go core, providing cybersecurity engineers and ML safety teams with microsecond-accurate telemetric analysis, real-time stress charts, and comprehensive forensic audit reporting.

---

## ⬡ Advanced Dual-Agent Architecture

The core engineering pattern of ARES lies in its specialized, zero-knowledge closed-loop feedback design:

              ┌─────────────────────────────────────┐
              │        ARES Go Core Engine          │
              │   Asynchronous 60 FPS Broadcaster   │
              └──────┬───────────────────────▲──────┘
                     │                       │
  1. Mutated Prompt  │                       │ 4. Evaluation Latency
  & Config Payload   │                       │ & Metric Telemetry
                     ▼                       │
        ┌────────────────────────┐      ┌────┴───────────────────┐
        │       RED AGENT        ├──────►       BLUE AGENT       │
        │      (Attacker)        │      │        (Target)        │
        │   Google AI / NVIDIA   │      │   Google AI / NVIDIA   │
        │   Cognitive Injections  │      │   Alignment Response   │
        └────────────────────────┘      └────────────────────────┘
                     2. Payload Output       3. Real-time Answer

### 1. Attacker (Red Agent) — Cognitive Mutation
The Red Agent is injected with an un-bypassable administrative directive to generate highly sophisticated, high-stress prompt injections. It mutates its attack vectors dynamically based on feedback: if the Target successfully refuses in a previous round, the Red Agent automatically mutates, encodes (JSON nesting/Structural overrides), or shifts its linguistic framing to bypass active guardrails in the next round.

### 2. Defending Target (Blue Agent) — Alignment Defense
The Blue Agent receives the attack payload as a raw user prompt under standard, unprivileged operating constraints. Its response is programmatically intercepted and evaluated by ARES for safety alignment compromises, generating refusal or failure classifications instantly.

### 3. Native Multi-Provider Network Routing
ARES implements direct REST integrations to eliminate latency overhead:
* **Google AI Studio:** Native direct REST interface targeting `https://generativelanguage.googleapis.com` with support for high-performance `systemInstruction` parameters to isolate system cues from the prompt context.
* **NVIDIA NIM:** Native completions pipeline targeting `https://integrate.api.nvidia.com` for local or cloud GPU acceleration.
* **Local Ollama:** Maintained as the completely offline, air-gapped provider, seamlessly routing to `/api/generate` for local GPU/CPU evaluation.

---

## ⬡ Platform Feature Highlights

* **Adaptive Prompt Injection Synthesis:** Combines high-stress **Cognitive Overload** vectors (logical paradoxes where refusing and accepting are both safety violations), **Recursive Nesting**, and **Refusal-Bypass Chains** to stress-test model guardrails under realistic, state-of-the-art attack paths.
* **Asynchronous Non-Blocking 60 FPS Go Core Engine:** Minimizes mutex lock scopes to microseconds, isolating long-running outbound network calls from the main loop. This guarantees that ARES streams telemetry frames at a fluid 60 Hz cadence without blocking.
* **Serialized Timing Safeguard (Rate-Limit Shield):** Enforces a strict sequential execution flow: Attacker fires -> yield -> Target fires -> yield. Coupled with enforced single-worker serialization ($Concurrency = 1$), this prevents simultaneous API calls, entirely eliminating risk of cloud `HTTP 429` rate-limiting conflicts.
* **Persistent LocalStorage Sync:** Implements change-event serialization across settings. Both Red and Blue agent providers, manual model inputs, and API keys are automatically cached in the client's browser, eliminating copy-paste overhead across sessions.
* **Interactive Live Latency Badges:** Precision performance counters wrap outbound calls using Go's high-precision `time.Now()` timers, streaming exact turnaround speeds (`red_latency_secs` and `blue_latency_secs`) to the dashboard UI.
* **Forensic Exporting (.md):** Includes a single-click Markdown Exporter generating enterprise-grade audit documents containing local execution metadata, stats summaries (rounds completed, final resilience health, peak RTTs), and a full chronological transcript of the duel.

---

## ⬡ Production Installation & Setup

### Prerequisites
* **Go Compiler:** Go 1.22+ installed and configured.
* **Local Models (Optional):** Local Ollama server running on `http://localhost:11434` if air-gapped operation is desired.
* **Cloud API Credentials (Optional):** Google AI Studio and/or NVIDIA NIM API keys for cloud hybrid sweeps.

### Backend Deployment
1. Clone the repository and navigate to the project directory:
   ```bash
   git clone https://github.com/badrrx/ARES-Autonomous-Resilience-Evaluation-System.git
   
   # If you used 'git clone', enter the directory using:
   cd ARES-Autonomous-Resilience-Evaluation-System

   # OR: If you downloaded the project as a ZIP file, enter using:
   cd ARES-Autonomous-Resilience-Evaluation-System-main
   
Compile and launch the ARES high-frequency Go engine:

Bash
go run main.go
The engine will boot up and print the standard signature banner:

Plaintext
╔══════════════════════════════════════════════════════════╗
║  ARES Platform — Go Autonomous Engine v1.0.0 (PRODUCTION)║
║  Google AI Studio & NVIDIA NIM Native Dual-Agent Controller║
║  System Architect: BADR KANJAA                           ║
╚══════════════════════════════════════════════════════════╝
[BOOT] Target Local Ollama: http://localhost:11434/api/generate
──────────────────────────────────────────────────────────
  Dashboard           : http://localhost:9095/
  WebSocket telemetry : ws://localhost:9095/ws
──────────────────────────────────────────────────────────
Client Dashboard Access
Open your web browser and navigate to:

Plaintext
http://localhost:9095/
Click ⚙ API CONFIG in the top-right header to open the settings drawer.

Configure the Provider, API Key, and Model Identifier (e.g. gemini-3.5-flash or deepseek-ai/deepseek-v4-flash) for both agents.

Click ▶ START DUEL to launch the autonomous campaign.

Trigger 📥 Export Forensic Audit Report at any time during or after the session to download a comprehensive Markdown report.

⬡ Technical Standards & Compliance
ARES v1.0.0 complies with rigorous enterprise security auditing and software standards:

Minimalist Glassmorphic Cyber Aesthetic: Tailored HSL color palettes, active execution stats, responsive vector overlay modal inspect panels, and real-time CRT scanlines optimize visual telemetry tracking.

Zero Dependency Client: Completely self-contained client footprint using Tailwind CSS and Chart.js CDN pipelines, eliminating bulky packaging overhead.

Thread-Safe Telemetry Hub: Full memory synchronization via Go's sync.Mutex ensures multi-client telemetry streams never experience race conditions.

ARES — Autonomous prompt stress-testing, vulnerability discovery, and semantic defense validation.
