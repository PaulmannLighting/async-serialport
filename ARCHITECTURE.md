# Architecture

`async-serialport` separates the async API from the blocking serial-port API.
The async halves communicate with a worker future that owns the serial port and
executes the blocking operations.

## Components

- `Reader<T>` implements `tokio::io::AsyncRead` and can temporarily request the
  worker's concrete serial port.
- `Writer<T>` implements `tokio::io::AsyncWrite` and can make the same request.
- `AsyncSerialPort` is the public extension trait that creates the async halves
  and worker future.
- `Worker<T>` is the explicit future type returned by `split`, owns the serial
  port, and receives internal `Message` commands.
- `SerialPortGuard<T>` provides temporary mutable access and returns the port to
  the worker when dropped.
- `Message<T>` defines the internal read, write, flush, and take-port protocol.

## Construction Flow

Callers call `AsyncSerialPort::split` on an opened serial port. The trait
implementation creates the worker and returns the async halves plus the worker
future. Callers spawn that future on their runtime of choice.

```mermaid
flowchart LR
    Port[serialport::SerialPort] --> Split[AsyncSerialPort::split]
    Split --> Worker[Worker future]
    Split --> Reader[Reader]
    Split --> Writer[Writer]
    Worker --> Runtime[caller-selected runtime]
```

## Message Flow

```mermaid
flowchart LR
    Reader[Reader AsyncRead] -->|Message::Read / Message::TakePort| Inbox[mpsc command channel]
    Writer[Writer AsyncWrite] -->|Message::Write / Message::Flush / Message::TakePort| Inbox
    Inbox --> Worker[Worker]
    Worker --> Port[serialport::SerialPort]
    Worker -->|oneshot result| Reader
    Worker -->|oneshot result| Writer
    Worker -->|temporary ownership| Guard[SerialPortGuard]
    Guard -->|Message::ReturnPort on command channel| Inbox
```

Each request sent to the worker contains a one-shot response channel. Reads,
writes, and flushes first try to send immediately. If the command channel is full,
the async half stores a boxed send future until capacity is available. It keeps
the response receiver until the operation completes.

## Read Path

1. `Reader::poll_read` completes a zero-capacity read immediately. Otherwise it
   sends a `Message::Read` with the caller's remaining `ReadBuf` capacity.
2. The worker checks how many bytes are available. It allocates a buffer only
   when there are bytes to read, and reads once up to the requested capacity.
   The reader copies the resulting bytes into the caller's `ReadBuf`.
3. If no bytes are available, the worker retains the request and polls a
   readiness response alongside the command channel. A lazily started helper
   waits with `poll` for native Unix TTYs or a 5 ms timer for ports without a
   readiness handle. Each wake allows another availability check.
4. Dropping the reader cancels the parked request. The worker also cancels its
   wait before returning or lending out the port. Closing a control socket
   interrupts the native helper, which closes its duplicate descriptor before
   ownership changes.

## Write Path

1. `Writer::poll_write` copies the caller's buffer into `Bytes`.
2. The writer sends `Message::Write` to the worker.
3. The worker writes the full buffer to the serial port.
4. The writer returns the accepted byte count after the worker reports success.

Flush and shutdown use the same request/response structure with
`Message::Flush`.

## Temporary Ownership Path

1. `Reader::take_serial_port` or `Writer::take_serial_port` sends
   `Message::TakePort` with a one-shot response channel.
2. The worker reserves the bounded command channel's additional return slot,
   tells any parked reader to retry on its next poll, stops the read wait,
   removes the concrete port from its `Option<T>`, constructs the guard, and
   sends that guard to the requester. If the requester is cancelled before
   receiving it, dropping the queued or rejected guard returns the port.
3. `SerialPortGuard<T>` owns the port and dereferences mutably to `T`. It also
   owns a permit for the bounded command channel's reserved return slot.
4. Dropping the guard uses that permit to send `Message::ReturnPort` through the
   same command channel without blocking or failing because the channel is full.
5. The worker restores the returned port. A later take request reserves the
   return slot again before ownership leaves the worker.

## Failure Modes

If the worker command channel or a response channel closes while an operation is
pending, the async half reports `std::io::ErrorKind::BrokenPipe`. Serial-port
operation failures are forwarded as `std::io::Error` values.

While `SerialPortGuard<T>` owns the port, read, write, flush, and competing
take-port commands receive `std::io::ErrorKind::NotConnected`. Once the guard is
dropped, commands resume against the same port value.

The worker future itself returns the owned serial port after all command senders
are dropped. A guard retains a sender until its drop path has returned the port.
Failed ordinary I/O response sends are ignored because they mean the requesting
async half no longer waits for the result.

## Linux UART Drain (Deferred)

Keep the current flush implementation for now. Revisit this decision if
outgoing drains contribute to missed read or ACK latency targets, or if
DATA retransmissions, ACK retry exhaustion, or ASH `0x51` errors recur
alongside drain stalls.

A flush currently calls `Write::flush` inside the same worker poll that
services reads. For a native Linux TTY, `serialport` calls `tcdrain`. The
readiness helper can report that bytes are available while that call is
waiting, but only the owning worker can read them.

Eight instrumented starts of a smik test gateway recorded 752 inbound ASH DATA
frames. The median time from UART readability to the actual read was 20.7 ms,
and 98.2% of cumulative read-ready wait time overlapped an outgoing drain.
The median time from UART readability to completion of the ACK drain was
24.5 ms, with a maximum of 83.3 ms. All 752 ACK drains completed on the host.
The runs produced no retransmitted DATA or ASH `0x51` errors, so the cause of
previous ACK retry exhaustion remains unconfirmed.

A read-only probe checked `TIOCOUTQ` and `TIOCSERGETLSR` on the same gateway's
`/dev/ttymxc3` (ARMv7, Linux 6.6.36, `imx-uart`) during one ordinary service
startup. All 24,000 queries to each ioctl succeeded. The probe observed 68
busy-to-idle transitions. In 86 samples the software queue was empty while the
UART still reported busy.

### Proposed Worker Design

- Keep one owning `Worker` future. Use nonblocking reads and partial writes
  for the native Linux path. Reuse the readiness helper to wake the worker for
  readable and writable events and timed drain checks. Keep port I/O in the
  worker and retain the runtime-agnostic API.
- Represent a flush as a pending request. After submitting all preceding bytes,
  hold later writes in order while continuing to service reads. Complete the
  flush when `TIOCOUTQ` reports zero queued bytes and `TIOCSERGETLSR` reports
  `TIOCSER_TEMT`. Arm timed checks only while a drain is pending.
  [Linux TTY ioctl reference](https://www.kernel.org/pub/linux/docs/man-pages/book/man-pages-6.11.pdf#page=1175)
- On a drain deadline or status error, fail the transport before sending more
  bytes. Cancel pending waits on shutdown and quiesce I/O before giving a
  `SerialPortGuard` exclusive access.
- Obtain a safe Linux transmit-status accessor in `serialport` before opting
  into this mode on supported native TTYs. Version 4.10.1 exposes
  `bytes_to_write()` for the software queue. The generic `nix` and `rustix`
  ioctl interfaces require unsafe calls.
  [serialport source](https://docs.rs/crate/serialport/4.10.1/source/src/posix/tty.rs)
  · [nix ioctl API](https://docs.rs/nix/latest/nix/macro.ioctl_read_bad.html)
  · [rustix ioctl API](https://docs.rs/rustix/latest/rustix/ioctl/fn.ioctl.html)

### Verification if Work Resumes

1. Hold a drain pending in a worker test and inject incoming bytes. Require
   read delivery before the drain is released and verify that later writes
   stay ordered. Exercise a drain deadline and confirm the worker releases
   the port cleanly.
2. In `ashv2`, keep processing incoming DATA while a send is pending. Use a
   stalled-drain test to require payload delivery before the drain is
   released, then verify the correct ACK is the next frame ahead of queued
   DATA. Keep the existing DATA ACK deadline anchored to send completion and
   cover peer ACKs that arrive before local drain completion.
3. Run eight matched control and candidate startup pairs on the test gateway
   with the same firmware, serial settings, workload, and instrumentation.
   Alternate the order within pairs. Compare median, 95th percentile, and
   maximum latency from UART readability through read, ACK enqueue, and ACK
   drain completion. Confirm reads progress during actual drains and count
   retransmissions, `0x51`, and service restarts. If the control produces no
   `0x51`, report the measured latency change and leave the historical cause
   open.
