# Milestone 2 — FIFO-order Uniform Reliable Broadcast (deadline: Wed Dec 9 2026, 23:59)

**Status: planned (2026-12-04), not started.** Milestone 1 is closed below (tag `m1-submitted`).

Spec: `../info/project/proj_description.md` §1.3 (Interface 2, FRB1–FRB5), §2.5, FAQ Q5, Q9–Q11, Q34. Grading: 40 % of the project; correctness 3.5/6 (net delay/loss/reorder, slow and crashed processes, at most a minority crashed), performance 2.5/6 (aggregate `d` lines of **all** processes in a fixed time, no faults, varying number of processes).

Guiding rule: **5 days.** Correct and simple first, then exactly one big optimization (Phase 4), measured and kept only if it wins. Anything that isn't on this list doesn't get built.

## Hard constraints (Milestone 1's list, plus)
- [ ] Every process broadcasts `1..m` (config = a single line `m`) and delivers from every process **including itself** (Q11: locally, without the network).
- [ ] `b seq` logged before the message first goes on the wire; `d sender seq` once per message, in FIFO order per sender.
- [ ] Own messages are delivered only once a majority has them, like everyone else's (uniform agreement: never deliver on broadcast).
- [ ] Memory independent of `m` and of how far behind a process is (Q34: no-failure tests are large) → only fixed-size per-origin / per-peer state, no per-message queues.
- [ ] Still: one UDP socket, ≤ 8 msgs/packet, ≤ 8 threads, no busy-waiting, stop network on SIGTERM/SIGINT then only flush the log, credit external code.
- [ ] **Every design idea cites where it comes from** in a code comment next to the code that implements it (hard requirement from the professors; table below). Code taken from outside also gets its link (§3.1).

## Design (target)
Majority-ack URB (book, Algorithm 3.5, no failure detector, Q10) + FIFO via a per-origin "next to deliver" counter, rewritten around **per-origin streams** so no message is ever queued:
- **Threads**: unchanged from M1: main does `sigwait` + shutdown; one worker thread runs a single event loop (poll → `recvmmsg` burst → handle → send/ack → periodic retransmit scan). No locks.
- **Payloads are never stored** (FAQ Q5): every sender/relayer regenerates the payload from `seq`; the wire still carries `len + payload` (payload-agnostic format).
- **Per origin `s` (n of them)**: `recvLow_s` + bitset (M1's `RxState`, "have" window `[recvLow, recvLow+W)`), `deliverNext_s`, `stable_s` (all seq < it are held by a majority), `allDone_s` (all seq < it are held **and** known stable by every process). For `s = me`: `recvLow = myNext`.
- **Per (origin `s`, peer `d`) stream** (n² small structs, ≈ 50 B each): what `d` acked from me for origin `s` (`ackLow` + bitmap), `d`'s stable, `lastSent` (one coarse timer per stream, not per message), and `peerHasLow[s][d]` = highest "`d` has all seq < x" seen in any packet from `d`.
- **Sending rule (one rule for broadcast, relay and retransmission)**: on stream `(s, d)` send seqs that I have, `d` hasn't acked, inside `d`'s window `[ackLow, ackLow+W)`, batched 8/packet. New ones immediately; unacked ones again after RTO (fixed, 500 ms like M1). Also send a header-only heartbeat on RTO while `d`'s known stable < mine.
- **Broadcast flow control**: the origin broadcasts `myNext` only while `myNext - deliverNext_me < W` (its own messages must reach a majority first).
- **Delivery**: `B_s` = majority-th largest of {my `recvLow_s`} ∪ {`peerHasLow[s][k]`}; `stable_s = max(stable_s, B_s, stable in received headers)`; deliver while `deliverNext_s < min(recvLow_s, stable_s)`. Majority = ⌊n/2⌋ + 1 counting myself. O(n) per origin per burst, no per-message counters.
- **Wire format** (u8 ids, u32 seqs, network order):
  - DATA: `type=1 | sender | origin | k (0..8) | recvLow | stable | allDone | k × (seq u32 | len u16 | payload)` (15 B header, ≤ 95 B)
  - ACK: `type=2 | sender | origin | recvLow | stable | W/32 mask words` (cumulative + bitmap like M1; one ACK per (sender, origin) per recv burst).
- **Window `W`** per origin: start with M1's `windowFor(n)` (3200/(n−1), clamped [32, 256]); retune in Phase 4.

Why it's correct (also for the exam): `d` is counted only once it has `m` (cumulative "have" low), and a process that has `m` keeps sending it on its streams to every peer that hasn't acked it (the relay). Delivery ⇒ majority has `m` ⇒ at least one **correct** process has it (crashes are a minority) ⇒ it reaches every correct process, which then all hold it ⇒ each one sees a majority ⇒ uniform agreement. FIFO: deliver strictly in seq order per origin. No duplication: `deliverNext` only grows. No creation: entries come only from the origin's stream.

Cost: Phase 2 relays every message to everyone: n(n−1) transmissions per broadcast (O(n²), fine for small n, heavy at n = 128). Phase 4 makes relays lazy (O(n) in fault-free runs).

## References (cite in code comments, next to the code that uses each idea)
Book = C. Cachin, R. Guerraoui, L. Rodrigues, *Introduction to Reliable and Secure Distributed Programming*, 2nd ed., Springer, 2011 (course textbook; local copy `../info/book/`, outside the repo — never commit it). All numbers below checked against the PDF (2026-12-05). Course files are cited by path under `info/`.

| Idea in our code | Source to cite | Where in code |
|---|---|---|
| URB spec (URB1–URB4) | Book §3.4.1, Module 3.3 (p. 81); project description §1.3, Interface 2 | file header |
| URB without a failure detector: relay on first receipt, deliver once `#ack[m] > N/2`; needs N > 2f | Book §3.4.3, Algorithm 3.5 "Majority-Ack Uniform Reliable Broadcast" (p. 84), built on §3.4.2 Algorithm 3.4 "All-Ack URB" (p. 82); `info/exercises/ex1_2.md` Exercise 4; FAQ Q10 | delivery rule, relay/sending rule |
| Correctness argument (uniform agreement via a correct process in the majority) | Book §3.4.3, "Correctness" paragraph after Algorithm 3.5 | comment above the delivery rule |
| FIFO: per-origin `next[s]`, deliver in seq order; uniform variant obtained by running it over URB | Book §3.9.2–3.9.3, Module 3.8 and Algorithm 3.12 "Broadcast with Sequence Number" (pp. 101–102); Lecture 3 C1 (FIFO order); FRB5 | `deliverNext_s` (our `pending` = the "have" window, no stored payloads) |
| Stubborn retransmission + duplicate elimination per stream | Book §2.4.3 Algorithm 2.1 "Retransmit Forever", §2.4.4 Algorithm 2.2 "Eliminate Duplicates" (pp. 35–37); our M1 | streams, receive window |
| Payloads regenerated from `seq`, never stored | FAQ Q5 (project description) | send path |
| Majority count with one cumulative "has all seq < x" per peer (instead of a set `ack[m]` per message) | Book Algorithm 3.5 (`#ack[m]`), kept cumulatively like TCP's cumulative ACK, RFC 9293 §3.4 | `peerHasLow`, `B_s` |
| Sliding window, cumulative ACK + bitmap of out-of-order seqs | Already cited in M1: RFC 9293 §3.4, RFC 4585 §6.2.1; selective ACK, RFC 2018 (https://www.rfc-editor.org/rfc/rfc2018) | streams, ACK format |
| Majority-th largest value via `std::nth_element` | https://en.cppreference.com/w/cpp/algorithm/nth_element | `B_s` computation |
| `allDone` watermark (everyone has it → stop resending it) | Book §3.9.6 Algorithm 3.14 "Garbage-Collection of Causal Past" (p. 106; there with a perfect FD, here only to stop sending, never for safety); Lecture 3 Algorithm 1' (gc) | Phase 4 |
| Lazy relay: non-origins relay only when the origin's progress stalls | Book §3.3.2 Algorithm 3.2 "Lazy Reliable Broadcast" (p. 78; relays when the origin is detected crashed); here a timeout replaces the perfect FD, which is safe because delivery still needs the majority rule of Algorithm 3.5 | Phase 4 |
| `recvmmsg` bursts | Already in M1 code; https://man7.org/linux/man-pages/man2/recvmmsg.2.html | receive loop |

- [x] Book section/algorithm numbers checked against the PDF (2026-12-05).

## Phase 0 — Setup (Fri Dec 4)
- [x] Work on branch `m2` (feature branch; merge to `main` at submission). M1 stays at tag `m1-submitted`. Created 2026-12-05.
- [x] Check Moodle: Testing Milestone 2 is open (Dec 2 → Dec 9, 23:59), **5 tests (0–4)**, `test.txt` with one integer 0–4 (invalid → test 0); 0–2 fast, 3–4 slower. Same zip structure as M1. `package.sh` now accepts 0–4.
- [ ] Ask on the forum / check (one line): may a relayer regenerate another origin's payload from `seq` (Q5)? If not, store the 4 B payload in the per-origin window (only changes the relayer's send path). Answer needed by the **STOP** marker in Phase 2.

## Phase 1 — Validation tooling (Fri Dec 4 – Sat Dec 5)
- [ ] `tools/validate_fifo.py LOGSDIR [--crashed ids]`: per process, `b` lines are exactly `1..k` in order; `d` lines: no duplicates, per sender exactly `1, 2, 3, …` (FIFO without gaps), `d s x` ⇒ `s` logged `b x` (no creation); uniform agreement: anything delivered by **any** process (crashed included) is delivered by every non-crashed one; validity: every non-crashed process delivered all of its own `b` lines. Whole lines only. Crashed ids from `stress.log` like `validate_pl.py`.
- [ ] `run_stress.sh` / `run_plain.sh`: `MODE=fifo` env var (default `perfect`) picks the stress mode, the config format (`m` vs `m 1`) and the validator. `bench.sh`: fifo config `2147483647`, report the sum of `d` lines over **all** outputs / s.
- [ ] Self-check the validator on handmade bad logs (gap, duplicate, out of order, agreement break).

## Phase 2 — Baseline: eager majority-ack URB + FIFO (Sat Dec 5 – Sun Dec 6)
- [ ] Config = `m` only; drop the receiver logic. Keep socket, signals, logger, `put/get`, `windowFor`, `recvmmsg` burst loop.
- [ ] Per-origin state, per-(origin, peer) streams, wire format above (bounds-check every packet, drop malformed).
- [ ] **STOP — tell the user before writing this step:** the payload-regeneration question (Phase 0) must have an answer here (relay send path for other origins' messages).
- [ ] Eager relay: every stream sends what the peer lacks (origin included) → plain textbook algorithm.
- [ ] Delivery rule + local self-delivery; `stable` in headers.
- [ ] Retransmit scan every 50 ms over active streams only; ACK per (sender, origin) per burst (re-ack duplicates).
- [ ] Manual 3-process run with `example/configs/fifo-broadcast.config`; then the quick set: P ∈ {3, 10} × M ∈ {100, 1 000} plain + stress + netem; ASan/UBSan stress run (`tools/sanitize.sh`).
- [ ] Moodle **CP1** (all tests) on the baseline.

## Phase 3 — Correctness matrix (re-run the quick set after every change)
- [ ] Plain: P ∈ {3, 10, 50, 128} × M ∈ {100, 1 000}; P = 3 and 10 with M = 100 000 (memory flat, RSS ≈ constant).
- [ ] netem (`tc`): P ∈ {3, 10, 50} × M = 1 000, plain and stress.
- [ ] Stress (STOP/CONT/TERM, minority TERM'd): P ∈ {3, 5, 10, 50} × M = 1 000; origin TERM'd mid-broadcast; a process SIGSTOP'd 20 s then CONT; M = 2147483647 starts without a huge allocation.

## Phase 4 — The one optimization: lazy relay (Mon Dec 7; only if Phase 2–3 are green by Sun night)
- [ ] Origin computes `allDone_s` = min over peers of min(acked `recvLow`, acked `stable`) and sends it in its headers.
- [ ] Non-origin streams for origin `s` stay silent unless `allDone_s` hasn't moved for `T_relay` (≈ 1 s) while I hold seqs ≥ `allDone_s` (origin crashed/slow, or some peer is behind) → then relay from `max(ackLow, allDone_s)` exactly as in Phase 2. Correctness is unchanged (the timeout only decides *when* relays happen, never *whether* deliveries are safe); fault-free runs drop from O(n²) to O(n) packets per message.
- [ ] Interleaved A/B with `bench.sh` (P ∈ {3, 10, 50, 128}, ≥ 3 × 10 s, medians; WSL noise is large, see M1 findings). Keep only if it wins; re-run Phase 3 quick set + stress with origin TERM'd.
- [ ] If time is left (optional, in this order, each A/B-measured): retune `W` budget; RTO 500 → 200 ms.
- [ ] Moodle **CP2**.

## Phase 5 — Freeze & submit (Tue Dec 8; submit by Tue evening, Wed only as buffer)
- [ ] Freeze; full Phase 3 matrix on the final build; `tools/package.sh <test>` → Moodle **CP3** on the exact zip.
- [ ] Merge `m2` → `main` (show commit message first), `tools/package.sh` without test → official submission (one attempt). Tag `m2-submitted`.
- [ ] Record CP results + benchmark numbers below.

## Not doing (unless a test fails because of it)
Failure detector, adaptive RTO, congestion control, per-message timers, payload storage, multiple worker threads, sender-side `sendmmsg`, compression, separate URB/FIFO/PL classes beyond what keeps the code readable.

## Understanding checkpoints (final exam)
- [ ] Can explain: why majority-ack gives uniform agreement without a failure detector (and why it needs a correct majority); why own messages wait for a majority; why FIFO needs only `deliverNext` per origin; why memory doesn't grow with `m`; why lazy relay is still correct when the origin crashes.

## M2 benchmark log
| Date | Change | P | aggregate d-lines/s | Max RSS | Notes |
|------|--------|---|---------------------|---------|-------|

## M2 Moodle checkpoint log
| Date | CP | Commit | Results | Notes |
|------|----|--------|---------|-------|

---

# Milestone 1 — Perfect Links (deadline: Oct 30 2026, 23:59)

**Status: finished and submitted (2026-10-30).** Official submission = `2639a22` (`submission/CP3/submission.zip`); official grading feedback: 7/7 tests passed (`submission/CP3/final-feedback.txt`).

Spec: `../info/project/proj_description.md` §1.2, §2.3, §2.4, FAQ. Grading: correctness 3.5/6 (must pass first), performance 2.5/6 (aggregate delivered msgs / fixed time, ranked vs other C/C++ submissions).

## Hard constraints (checked before every submission)
- [ ] C++17, CMake template unchanged outside `template_cpp/src/`; builds warning-free with the template's `-Werror` flags (gcc 11.4, cmake 3.22).
- [ ] No 3rd-party libs. UDP only, point-to-point, **one UDP socket per process** (bound to own port, used for send + receive).
- [ ] ≤ 8 messages per packet. Payload treated as opaque bytes; never use that payloads are sequential or that `m` is known.
- [ ] ≤ 8 threads per process; 2 cores / 4 GiB shared by up to 128 processes → **no busy-waiting**, small per-process memory.
- [ ] SIGTERM/SIGINT: stop all network activity immediately, then only write the output file. SIGSTOP/SIGCONT may pause us at any time.
- [ ] Output: `b seq` (sender, logged **before** the message first hits the wire), `d sender seq` (receiver, once per message). Whole lines only, `\n`-terminated, no duplicates, file ≤ 64 MiB. Never create/use `deploy/` or `logs/`.
- [ ] Little stdout/stderr (trimmed at 1 MiB): no per-message prints.
- [ ] Credit any code taken from the internet with a link comment (§3.1).

## Moodle testing checkpoints (official correctness feedback)
Testing Milestone 1 is open (Oct 16 → Oct 30, 23:59): unlimited submissions, one test per submission, pass/fail only, no performance score. 7 tests (0–6); 0–3 return fast, 4–6 can take longer. Upload `submission.zip` (contents of `template_cpp/`, after `cleanup.sh`) plus `test.txt` holding a single integer 0–6. "Setup script failed" = wrong zip structure. This complements the local checks (it doesn't replace them): it's the only run in the real grading environment, but gives no details on why a test fails.
- [x] **CP0** (end of Phase 0): bare template → test 0. Expect a fail (no output), but no "setup script failed" → packaging + compiler OK.
- [x] **CP1** (end of Phase 1, baseline passes local manual run): tests 0–6. Start 4–6 first since they are slow. Any fail → fix before Phase 5.
- [x] **CP2** (end of Phase 5, after the last kept optimization): tests 0–6 again; optimizations must not break correctness.
- [x] **CP3** (Phase 6, the exact zip to be submitted officially): tests 0–6 on that same zip.
- [x] Record each checkpoint's results (commit hash, test → 0/1) in the log at the bottom.

### Preparing the submission files (Claude does this; the user only uploads)
Same procedure for every checkpoint and for the official submission. Wrapped in `tools/package.sh <test>` once it exists (Phase 0). `zip` isn't installed, so Python's built-in `zipfile` module is used instead.
1. Commit state: working tree clean, note the commit hash (`git rev-parse --short HEAD`) for the checkpoint log.
2. Build check: `cd template_cpp && ./build.sh` must succeed with zero warnings.
3. Clean: `./cleanup.sh` (removes `bin/da_proc` and `target/`).
4. Zip the **contents** of `template_cpp/` (no top-level folder, no `.gitignore`), from inside `template_cpp/`:
   `python3 -m zipfile -c ../submission.zip bin build.sh cleanup.sh CMakeLists.txt run.sh src`
5. Verify the structure: `python3 -m zipfile -l ../submission.zip` must show `build.sh`, `run.sh`, `cleanup.sh`, `CMakeLists.txt`, `bin/…`, `src/…` at top level, and no `target/` or `bin/da_proc`.
6. Verify it builds from the zip: extract into a fresh temp dir (`python3 -m zipfile -e`), `chmod +x *.sh` (Python's extractor drops file permissions), `./build.sh`, and do a quick 3-process run.
7. Testing milestone only: `printf '%d\n' <test> > test.txt` in the repo root (single integer 0–6). Official submission: **no** `test.txt`.
8. Hand-off: `submission.zip` (+ `test.txt`) are stored in the parent folder:, `/home/pablo/MA3/DA/submission/`, reachable from Windows at `\\wsl.localhost\Ubuntu-22.04\home\pablo\MA3\DA\submission\`. Both are git-ignored. The user uploads them to Moodle and reports the 0/1 results.

## Design (target, built incrementally)
- **Threads**: main (blocks SIGTERM/SIGINT in all threads, waits with `sigwait`, runs shutdown), receiver thread, sender/retransmit thread. Logger flushing piggybacks on these (separate writer thread only if profiling says so).
- **Wire format** (fixed byte order):
  - DATA: `type=1 | u8 sender_id | u8 k (≤8) | k × (u32 seq | u16 len | payload)`
  - ACK: `type=2 | u8 sender_id | u32 cumulative (all seq < it delivered) | u8 k | k × u32 seq` (acks the packet just received)
- **Sender** (per destination; M1 has one): sliding window of `W` slots (ring indexed by `seq % W`), slot = {in-flight + last-send time | acked}. Window base advances on contiguous acks / cumulative ack. Payload regenerated from seq on retransmit (FAQ Q5) → nothing stored per message. New messages are batched 8 per packet.
- **Retransmission**: adaptive RTO from ack RTTs (EWMA srtt/rttvar, Karn's rule, RTO = srtt + 4·rttvar, clamped, exponential backoff on timeout). Reference: RFC 6298 (https://www.rfc-editor.org/rfc/rfc6298).
- **Receiver**: per sender `low` (all seq < low delivered) + `W`-bit ring bitset for `[low, low+W)` → O(n·W) memory (FAQ Q34 reclamation). Deliver on first receipt (PL has no ordering), **always re-ack duplicates**.
- **Logger**: append lines into a large in-memory buffer; flush with one `write()` when it passes a threshold and at shutdown. Never write partial lines.
- **Shutdown**: on signal → set atomic `stop` → threads check it right after every `recv`/before every send and exit (recv uses a short timeout/poll) → join → final flush → exit.
- **Reuse for M2**: keep `PerfectLink` a module with `send(dest, payload)` + deliver callback, multi-destination ready, so URB/FIFO stack on top without rewrites.
- **Not doing** (unless measurements demand it): congestion control beyond window + RTO backoff, compression, lock-free structures, custom allocators.

## Phase 0 — Setup (Day 1, Oct 23)
- [x] Build the untouched template: `cd template_cpp && ./build.sh`; run the 3-process manual example from §2.4. (Upstream stores the `.sh`/`.py` scripts without the executable bit → made them executable, so the zip carries it too.)
- [x] Verify netem on WSL loopback: `sudo tc qdisc add dev lo root netem delay 200ms 50ms loss 10% 25% reorder 25% 50%`, ping localhost, then `sudo tc qdisc del dev lo root`. Note: `tools/tc.py` pipes the VM password `dcl` to sudo → run its commands manually or pass your own password locally (don't commit it).
- [x] Remove the `hello.c` demo: drop it from `src/CMakeLists.txt` `SOURCES` and the `hello()` call in `main.cpp`.
- [x] Packaging script `tools/package.sh <test>`: automates steps 2–7 of "Preparing the submission files" above.
- [x] Moodle checkpoint **CP0** (see above).

## Phase 1 — Baseline, correctness first (Days 1–2)
- [x] Parse config `m i` (receiver = i); read hosts via the template `Parser`; don't preallocate anything of size `m` (m can be MAX_INT).
- [x] UDP socket + wire format encode/decode (bounds-check every received packet; drop malformed).
- [x] Logger + signal/shutdown path (sigwait, stop flag, join, flush).
- [x] Sender: window W (start 1024), 1 msg/packet, fixed RTO (e.g., 200 ms) — simplest correct version.
- [x] Receiver: `low` + bitset dedup, deliver, ack every packet (incl. duplicates).
- [x] Manual 3-process run with `example/` files; outputs look right.

## Phase 2 — Validation tooling (Day 2)
- [x] `tools/validate_pl.py LOGSDIR [--crashed ids]` (or parse saved stress output for `Sending SIGTERM to process N`):
  - every line matches `^b \d+$` / `^d \d+ \d+$`, file ends with `\n`, size ≤ 64 MiB;
  - senders: `b` lines are exactly 1..k, no gaps/dups;
  - receiver: no duplicate `d` (PL2); every `d s q` has `b q` in sender s's log (PL3);
  - if receiver and sender s are both correct: all `b` of s delivered (PL1).
- [x] `tools/run_stress.sh P M WAIT [tc]` = mkdir `runs/<ts>`, `(sleep WAIT; echo) | tools/stress.py perfect -r template_cpp/run.sh -l runs/<ts> -p P -m M | tee runs/<ts>/stress.log`, then validator.
- [x] Optional dev build with ASan/UBSan via `tools/sanitize.sh` (direct `g++ -fsanitize=…`, template CMake untouched); clean on a 4-process stress run. ThreadSanitizer aborts at startup on this WSL kernel (ASLR mapping), so it is not used.

## Phase 3 — Correctness matrix (Days 2–3, re-run after every optimization)
- [ ] P ∈ {2, 3, 10, 50, 128} × M ∈ {10, 1 000, 100 000} without tc, no interference (`tools/run_plain.sh`). Done: all M ∈ {10, 1 000}; M = 100 000 for P ∈ {2, 3, 10, 50}. P = 128, M = 100 000 now done too (2026-10-26, 150 s wait): 12.7 M delivered, all validator checks OK; receiver log 140 MB, so only the 64 MiB cap is exceeded (TA: not a grading issue; checked with `validate_pl.py --ignore-size`).
- [ ] Same with `tc` netem (delay/loss/reorder) on. Done (OK): P = 3, M = 1000 plain and with stress interference (2026-10-24); P = 10, M = 1000 plain and with stress interference (2026-10-26, user's terminal). P = 50, M = 1000 plain and with stress interference (3 procs TERM'd) under netem: OK (2026-10-26, user's terminal). Frozen build, all OK (2026-10-27, user's terminal): P = 128 M = 1000 plain and stress (9 TERM'd), P = 3 M = 100 000 plain and stress, P = 10 M = 20 000 plain and stress (2 TERM'd). ASan/UBSan stress clean (P = 4 M = 3000, P = 10 M = 5000 incl. receiver TERM'd). Not run: P = 128 M = 100 000 under netem.
- [ ] Same with stress interference (STOP/CONT/TERM), incl. receiver being TERM'd (PL1 then not required). Done (all OK, `tools/run_stress.sh`): P ∈ {2, 3, 10} × M ∈ {10, 1 000, 100 000}, P = 50 × {10, 1 000}, P = 128 × {10, 1 000}; receiver TERM'd in P = 3, M = 10. P = 50 and P = 128 with M = 100 000 now done too (2026-10-26; P = 128: 2 procs TERM'd, 12.5 M delivered, OK with `--ignore-size`; receiver log over 64 MiB).
- [ ] Edge cases: receiver started last / paused long (SIGSTOP), sender killed mid-batch, SIGTERM under max load (no partial lines), hosts with trailing spaces/newlines, M = 2147483647 (no huge allocation). Done (OK, no `tc`): receiver started 6 s after the senders, hosts file with trailing spaces/tab/blank line/no final newline, SIGTERM under max load ×5 (no partial lines), M = 2147483647 (RSS ≈ 4 MB). Sender killed mid-run (P = 10, M = 20 000, sender 2 TERM'd after 7 728 b lines) and receiver paused 20 s with SIGSTOP (P = 3 and 10, M = 20 000): all OK (2026-10-26). Note: in the P = 3 kill test the sender had already finished, so only P = 10 is a true mid-run kill.
- [x] Moodle checkpoint **CP1** (tests 0–6) — all passed (2026-10-25); safe to optimize.

## Phase 4 — Benchmark harness (Day 3)
- [x] `tools/bench.sh P SECONDS`: hosts for P procs, config `<huge m> 1`, start all with `taskset -c 0,1` (2 cores like the grader), no tc, wait SECONDS (grader ≈ 2 min; use 30–60 s locally), SIGTERM all, wait for exit, report receiver `d` lines / SECONDS, output size, max RSS (`/usr/bin/time -v` or `/proc/<pid>/status`).
- [x] Record baseline numbers for P ∈ {2, 10, 50, 128} in the log below.

## Phase 5 — Performance (Days 4–5; one change at a time, measure, keep only wins, re-run Phase 3 quick set)
- [x] Batch 8 messages per DATA packet (ACK now lists the seqs of the packet it answers, so this also coalesces acks per packet).
- [x] Ack coalescing (done: one cumulative `low` + 64-bit mask ACK per sender per receive burst): cumulative ack + per-packet seqs; consider one ack per recv batch.
- [x] `recvmmsg` / `sendmmsg`: receiver done (burst of 64). Sender-side sendmmsg tried: no measurable gain within noise (4 P values × 3 interleaved runs) → reverted.
- [x] Tune W: window = 3200/(n-1) rounded down to a multiple of 32, clamped to [32, 256] (n=2 → 256, n=10 → 256, n=50 → 64, n≥100 → 32); ACK bitmap is window/32 words. Budget sweep (interleaved, 4 repeats): 3200 > 1600 at P=30/50, ≥6400 no clearer win.
- [ ] Bigger `SO_RCVBUF`/`SO_SNDBUF` (check effective size with `getsockopt`).
- [ ] Adaptive RTO (replaces fixed) — mostly helps the tc/loss tests. Not started: perf runs have no network faults; fixed 100 ms RTO was not clearly better than 500 ms under the old scheme.
- [x] Logger: hand-rolled int→text into a fixed buffer (flush at 64 KiB). Interleaved A/B: neutral to slightly better (P=2 +40 %, P=128 +30 %, others within noise). `perf` is not installed; flush off the hot path not needed.
- [x] Check: finished processes use ≈ 0 CPU (0.01–0.02 s per 10 s idle), 2 threads per process, RSS ≈ 4 MB (also at P = 128).
- [x] Output size: no guard needed. TA (Moodle forum, Valentin Porchet): if the log format is right, ignore the 64 MiB limit; a test that hits it only measures raw throughput. Never add debug lines to the log, never double-deliver.
- [x] Moodle checkpoint **CP2** (tests 0–6) — all passed (2026-10-26, template_cpp at 705160e).

## Phase 6 — Freeze & submit (Days 6–7, submit by Oct 29 evening, servers get slow near deadlines)
- [x] Full Phase 3 matrix passes on the final build; Moodle checkpoint **CP3** (tests 0–6) on the exact zip to submit. CP3 all passed; Phase 3 matrix as recorded above (P = 128 M = 100 000 under netem never run).
- [x] Remove debug prints; stdout minimal (no stdout/stderr output in `src/`).
- [x] `tools/package.sh`; unzip into a temp dir, `./build.sh` there, run one stress test from the unzipped copy.
- [x] Official **submitting** milestone: one attempt only, `submission.zip` without `test.txt`. Submitted 2026-10-30 (`2639a22`); result: 7/7 passed, "Overall result: success".
- [x] Tag the commit (`m1-submitted`). Tagged `2639a22`, pushed to origin (2026-12-04).

## Understanding checkpoints (final exam tests the project)
- [ ] Can explain: why stubborn links + dedup give PL1–PL3; why `b` is logged before sending; how the window + cumulative ack bounds memory; what happens on SIGSTOP/SIGTERM.

## Benchmark log
| Date | Change | P | msgs/s (receiver d-lines/s) | Output MiB | Max RSS | Notes |
|------|--------|---|-----------------------------|------------|---------|-------|
| 2026-10-25 | baseline (fc3c7c1) | 2 | 66 k | 14.1 (20 s) | 3 MiB | 20 s run |
| 2026-10-25 | baseline (fc3c7c1) | 10 | 97 k | 19.8 (20 s) | 4 MiB | 20 s run |
| 2026-10-25 | baseline (fc3c7c1) | 50 | 184 k | 57.5 (30 s) | 4 MiB | 30 s run |
| 2026-10-25 | baseline (fc3c7c1) | 128 | 87 k | 26.5 (30 s) | 4 MiB | 30 s run |
| 2026-10-25 | batch 8/packet + list ack | 2 | 225 k | 50.5 | 3–4 MiB | 20 s run; validator OK (P=3 M=1000, P=10 M=100000) |
| 2026-10-25 | batch 8/packet + list ack | 10 | 198 k | 41.1 | 3–4 MiB | 20 s run; validator OK (P=3 M=1000, P=10 M=100000) |
| 2026-10-25 | batch 8/packet + list ack | 50 | 230 k | 47.1 | 3–4 MiB | 20 s run; validator OK (P=3 M=1000, P=10 M=100000) |
| 2026-10-25 | batch 8/packet + list ack | 128 | 212 k | 43.8 | 3–4 MiB | 20 s run; validator OK (P=3 M=1000, P=10 M=100000) |
| 2026-10-25 | (A/B, medians of 3 × 10 s, interleaved) batch+list-ack | 2/10/50/128 | 124 k / 141 k / 260 k / 176 k | – | – | same-binary runs vary 2–8×, so only compare interleaved medians |
| 2026-10-25 | + recvmmsg/sendmmsg receiver + cumulative/bitmap ack | 2/10/50/128 | 75 k / 304 k / 707 k / 355 k | – | – | P=2 regressed (latency-bound: W/RTT); P≥10 2–3× better. Validator OK: plain P=10,50,128; stress P=3,5,10 |
| 2026-10-25 | + window scaled by P (budget 3200) | 2/10/50/128 | 524 k / 421 k / 323 k / 199 k | – | – | 3 × 10 s medians; P=2 ~5×. Validator OK: plain P=2,10,50,128; stress P=3,10 |
| 2026-10-25 | + hand-rolled logger | 2/10/50/128 | A/B medians vs previous: 308 k vs 222 k / 536 k vs 448 k / 920 k vs 940 k / 433 k vs 295 k | – | – | machine was faster this session; only the relative A/B is meaningful |

Findings so far (2026-10-25):
- Benchmark noise on WSL is huge (identical binary: 85 k–270 k msgs/s at P=2). Always compare interleaved A/B runs (`BIN=… tools/bench.sh`, `CPUS=…`), ≥3 repeats, use medians; `msgs_per_cpu_s` is a steadier secondary metric.
- Window W sweep (16/32/64/128) and RTO sweep (20/50/100/500 ms) with the old ack scheme: no clear winner within the noise; RTO 20 ms is clearly bad (retransmit storms at P=128). Kept W=32, RTO=500 ms, scan 50 ms.
- Receive-buffer drops (`/proc/net/snmp` RcvbufErrors) ≈ 6 k per 15 s run at P=128. `rmem_max` here is 212992, so SO_RCVBUF cannot be raised without privileges.
- Cost is per datagram (~40 µs CPU on WSL loopback): fewer datagrams (batching, ack coalescing) was the big win.
- P=2 is latency-bound (throughput ≈ W / RTT) → try window scaled up when there are few processes.

## Moodle checkpoint log
| Date | CP | Commit | Results (test: 0/1) | Notes |
|------|----|--------|---------------------|-------|
| 2026-10-24 | CP0 | 20cd420 + uncommitted Phase 0 changes | 0: 0 | Setup and build OK; failed only because no `proc0N.output` files exist (expected for the bare template). |
| 2026-10-25 | CP1 | fc3c7c1 (zip built 2026-10-24 17:15) | 0–6: all 1 | Feedback only says "No Error" per test; stored in `submission/CP1/`. |
| 2026-10-26 | CP2 | 705160e (template_cpp unchanged since c41b9f9) | 0–6: all 1 | Batching, coalesced bitmap ACKs, recvmmsg/sendmmsg receiver, window scaled by P, hand-rolled logger. Feedback in `submission/CP2/`. |
| 2026-10-30 | CP3 | 2639a22 (zip identical to `template_cpp/src` at that commit) | 0–6: all 1 | Exact zip submitted officially. Feedback in `submission/CP3/`. |
| 2026-10-30 | Official | 2639a22 | 0–6: all 1 (7/7) | "Overall result: success" (`submission/CP3/final-feedback.txt`). |

## Later (after M1)
- [ ] Milestone 3 Lattice Agreement (Dec 30). (Milestone 2: planned at the top of this file.)
- [ ] Recruiter-facing README once implementations exist.
