# How it works

**English** · [Español](es/how-it-works.md) · [Back to the README](../README.md)

You do not need this to use the engine. It is here for when you want to know why it does what it does.

## The idea

Saving to a file on disk is quick. Your backend is not always. So the engine separates the two: first it saves the message
and answers the sender, and then it delivers it, without hurry.

That file is known as a *write-ahead log*, or WAL. That is where the name comes from.

## The journey of a message

```text
   sender
     │  POST /webhook
     ▼
 1. check          signature, size, valid JSON
     ▼
 2. save           ingestions/    several messages at once, and then 200
     ▼
 3. close the file processing/    every 10 seconds, or at 1 MiB
     ▼
 4. deliver        your backend   several files and messages at once
     │
     ├── accepted ──► when the whole file is done, it is deleted
     ├── refused  ──► failed/
     └── error    ──► it is tried again later
```

1. **Check.** What is not valid is refused here, before it takes up any disk.
2. **Save.** All the messages that arrive at the same time are written together and forced to disk with one `fsync`. The more
   there are, the more fit in each write. That is why it is fast without giving up safety. Only then does each sender get its
   `200`.
3. **Close the file.** When it is big enough or old enough, it moves to `processing/` and another one is opened.
4. **Deliver.** There are `WORKERS` files at once, and `SINK_CONCURRENCY` messages of each. Every so often it notes down how
   far it has got (the *checkpoint*), so as not to start again after a crash.

## What it guarantees, exactly

**Saved.** There is a `200` only after the `fsync`. If the disk fails, all the messages of that write get a `503`. It is as
reliable as your disk: some say that they have saved when they have not.

**At least once.** After a crash, each file that was being delivered can repeat up to `CHECKPOINT_INTERVAL` - 1 +
`SINK_CONCURRENCY` messages: 57 by default. There can be more if a full disk did not let it note its progress. A clean stop
repeats almost nothing: only what your backend had not answered in time, and what was delivered behind a message that was
stuck.

**Without losing any.** A file is deleted only after it was read to the end, with every message either delivered or saved in
`failed/`. If it cannot write to `failed/`, it keeps the file and tries again.

**Without giving up for no reason.** A message that fails goes to `failed/` only if all this happens, in this order:

1. It has stopped its file `MAX_LINE_ATTEMPTS` times in a row.
2. It fails again.
3. After that, your backend accepts one of the next `SINK_CONCURRENCY` messages of the same file. If none of them can be
   the proof, `SINK_PROBE_URL` has to answer `2xx`.
4. It is sent once more, in case the backend had just come back, and it fails.

What was accepted before, or in other files, does not count. If several messages fail, it gives up on them one at a time.
The count starts again when the engine restarts.

**In order, only with `WORKERS=1` and `SINK_CONCURRENCY=1`,** and while your backend and your disk work well. A file that is
left for later goes out after newer ones.

**What it does not do:** copies on other machines, HTTPS, or delivering exactly once.

## What is in the data folder

| File | What it is |
| :--- | :--- |
| `ingestions/*.list` | The file being written now. One message per line. |
| `processing/*.list` | Closed files, waiting or being delivered. |
| `processing/*.list.ckpt` | How far each one has got. |
| `failed/*.bad` | Messages that could not be delivered: number, reason and message, separated by tabs. |
| `failed/*.list` | Whole files that were given up on. Only with `MAX_FILE_ATTEMPTS`. |
| `spool.lock` | Prevents two engines from using the same folder. |

For a moment you may also see:

| File | What it is |
| :--- | :--- |
| `processing/*.list.gc` | A delivered file that is being deleted. |
| `failed/*.bad.txn` | Failed messages that are being written. |
| `processing/*.list.quarantine` | A whole file that is being moved to `failed/`. |

If the engine is killed halfway, it finishes these jobs on the next start. Do not touch them.

Only the user of the engine can read the files, because they hold what the webhooks brought. On Windows they have the
permissions of the folder above: put `DATA_DIR` in a private one.

## When it starts

Before accepting requests it moves to `processing/` what was left in `ingestions/`, finishes what was halfway, and queues it
all from oldest to newest.

## When it stops

It shares out `SHUTDOWN_TIMEOUT` like this:

| Up to | What it does |
| :---: | :--- |
| 60% | Finishes the requests that had already arrived. It accepts no more, and starts no more deliveries. |
| 85% | Saves everything and closes the file. |
| 90% | Waits for the deliveries on their way. It cuts off the ones left, and repeats them on the next start. |

## Memory

It does not grow with the traffic: `MAX_BODY_MEMORY` limits the requests that arrive, `MAX_INFLIGHT_BYTES` what is waiting for
the disk, and each file being delivered has up to `SINK_CONCURRENCY` messages in memory.

Each request reserves twice its size as soon as it starts to arrive. By default, about 128 slow uploads of 1 MiB fill the
limit, and the rest get `503 body_memory_full` for up to `READ_TIMEOUT`. A proxy that waits for the whole request avoids it.
