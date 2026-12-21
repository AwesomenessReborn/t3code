import * as NodeEvents from "node:events";
import * as NodeWorkerThreads from "node:worker_threads";

import * as HostProcess from "@t3tools/shared/HostProcess";
import {
  readImageDimensions,
  readImageOrientation,
  type ImageDimensions,
} from "@t3tools/shared/imageDimensions";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as RcRef from "effect/RcRef";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";

import { rawAsset } from "../rawAsset.ts";
import { mediaFileRevision, statMediaFile, type OpenMediaFile } from "./MediaFile.ts";

// A smaller file is there as soon as a thumbnail would be made.
const MIN_FILE_BYTES = 128 * 1024;
const MAX_FILE_BYTES = 32 * 1024 * 1024;
// A 6K screenshot has 20 million.
const MAX_PIXELS = 21_000_000;
const DECODED_BYTES_PER_PIXEL = 16;
const MAX_KEPT = 256;

const workerSource = rawAsset("assets/thumbnail.raw.cjs");

class ImageThumbnailError extends Schema.TaggedError<ImageThumbnailError>()("ImageThumbnailError", {
  stage: Schema.Literals(["worker-start", "worker-message", "file-read"]),
  cause: Schema.Defect(),
}) {
  override get message(): string {
    return `Failed to make a thumbnail (${this.stage}).`;
  }
}

/** Gives the function that asks the worker, which fails as soon as the worker is gone. */
const startWorker = Effect.gen(function* () {
  const { worker, ended } = yield* Effect.acquireRelease(
    Effect.try({
      try: () => {
        const worker = new NodeWorkerThreads.Worker(workerSource, {
          eval: true,
          workerData: import.meta.url,
        });
        const ended = new AbortController();
        // An error without a listener would end the server. Whoever waits for an answer has one.
        worker.on("error", () => {}).on("exit", () => ended.abort());
        return { worker, ended: ended.signal };
      },
      catch: (cause) => new ImageThumbnailError({ stage: "worker-start", cause }),
    }),
    ({ worker }) => Effect.promise(() => worker.terminate()),
  );
  const ask = (image?: ImageDimensions & { readonly bytes: Uint8Array<ArrayBuffer> }) =>
    Effect.tryPromise({
      try: async (signal) => {
        const answer = NodeEvents.EventEmitter.once(worker, "message", {
          signal: AbortSignal.any([signal, ended]),
        });
        if (image) worker.postMessage(image, [image.bytes.buffer]);
        return (await answer)[0] as Uint8Array | null;
      },
      catch: (cause) => new ImageThumbnailError({ stage: "worker-message", cause }),
    });
  // Its first message comes unasked, once it has loaded its package.
  yield* ask();
  return ask;
});

export class ImageThumbnails extends Context.Service<
  ImageThumbnails,
  {
    /** A small JPEG of a large PNG or JPEG, or null when the file itself should be sent. */
    readonly get: (path: string, file: OpenMediaFile) => Effect.Effect<Uint8Array | null>;
  }
>()("t3/assets/ImageThumbnails") {}

const make = Effect.gen(function* () {
  const platform = yield* HostProcess.Platform;
  const availableMemory = yield* HostProcess.AvailableMemoryBytes;
  const kept = new Map<string, Uint8Array | null>();
  const oneAtATime = yield* Semaphore.make(1);
  let startAgainAt = 0;
  // Its memory grows with its largest image and goes back once it has nothing to do.
  const sharedWorker = yield* RcRef.make({
    acquire: startWorker.pipe(
      Effect.timeout("2 seconds"),
      Effect.tapError(() =>
        Effect.map(Clock.currentTimeMillis, (now) => {
          startAgainAt = now + 60 * 60_000;
        }),
      ),
      Effect.tapError((cause) =>
        Effect.logWarning("No thumbnails for an hour: their worker did not start.", { cause }),
      ),
    ),
    idleTimeToLive: "30 seconds",
  });

  const shrink = Effect.fn("ImageThumbnails.shrink")(function* (
    path: string,
    file: OpenMediaFile,
    revision: string,
  ) {
    // The request before this one may have had the same image, or found out that nothing works.
    const known = kept.get(revision);
    if (known !== undefined) return known;
    if ((yield* Clock.currentTimeMillis) < startAgainAt) return null;
    // An agent can write a larger image into the file meanwhile, so only as much as it had.
    const bytes = new Uint8Array(Number(file.info.size));
    yield* Effect.tryPromise({
      try: async () => {
        for (let at = 0, read = -1; at < bytes.length && read !== 0; at += read) {
          read = (await file.handle.read(bytes, at, bytes.length - at, at)).bytesRead;
        }
      },
      catch: (cause) => new ImageThumbnailError({ stage: "file-read", cause }),
    });
    if (mediaFileRevision(yield* statMediaFile(path, file)) !== revision) return null;
    const size = readImageDimensions(bytes);
    if (size === null || size.width * size.height > MAX_PIXELS) return null;
    // The thumbnail of a turned photo would lie on its side.
    if (readImageOrientation(bytes) !== 1) return null;
    // At most a quarter of what is free. A Mac counts its file cache as used, so it cannot tell.
    const needed = size.width * size.height * DECODED_BYTES_PER_PIXEL;
    if (platform !== "darwin" && needed > availableMemory() / 4) return null;
    const ask = yield* RcRef.get(sharedWorker);
    const thumbnail = yield* ask({ bytes, ...size }).pipe(
      // One that failed, hangs or works for a request that is gone never sees another image.
      Effect.onError(() => RcRef.invalidate(sharedWorker)),
      Effect.tapError((cause) => Effect.logWarning("Failed to make a thumbnail.", { cause })),
      Effect.orElseSucceed(() => null),
    );
    if (kept.size >= MAX_KEPT) kept.delete(kept.keys().next().value!);
    kept.set(revision, thumbnail);
    return thumbnail;
  }, Effect.scoped);

  const get = Effect.fn("ImageThumbnails.get")(function* (path: string, file: OpenMediaFile) {
    const { size } = file.info;
    if (!/\.(png|jpe?g)$/i.test(path) || size < MIN_FILE_BYTES || size > MAX_FILE_BYTES) {
      return null;
    }
    const revision = mediaFileRevision(file.info);
    const known = kept.get(revision);
    if (known !== undefined) return known;
    return yield* shrink(path, file, revision).pipe(
      oneAtATime.withPermits(1),
      // For the wait, the read and the decoding together. After that the file itself is sent.
      Effect.timeout("3 seconds"),
      Effect.orElseSucceed(() => null),
    );
  });
  return ImageThumbnails.of({ get });
});

export const layer = Layer.effect(ImageThumbnails, make);
