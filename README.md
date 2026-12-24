# CSE4074 — Mini-Speedtest (Distributed Network Performance Measurement System)

Shared protocol and interface specification: [docs/ortak-protokol-tasarimi.pdf](./docs/ortak-protokol-tasarimi.pdf)

## Project Structure

```text
cse4074-mini-speedtest/
├── docs/                 # Protocol and design specifications
│   └── ortak-protokol-tasarimi.pdf
├── src/
│   ├── common/           # Shared protocol, TCP framing, and SessionTable (Person A & B)
│   ├── directory/        # Directory Server (Person A)
│   ├── measurement/      # Measurement Server — TCP (Person A) + UDP & loss/delay (Person B)
│   └── client/           # Client — TCP upload/download (Person A) + UDP & CLI (Person B)
├── tests/                # T1–T9 test scripts
├── experiments/          # E1–E3 experiment scripts, raw outputs, and plots
├── report/               # Final project report (PDF) and sequence/threading diagrams
├── .gitignore
└── README.md
```

## Branch Workflow
- `main`: Integrated, working code
- `part-a` (Person A): Directory Server, Measurement Server TCP, Upload/Download, Framing
- `part-b` (Person B): Measurement Server UDP, Loss/Delay simulation, Client UDP & Parallel CLI
