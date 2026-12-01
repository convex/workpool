/**
 * Where a job's args, onComplete context and return value live when they are
 * too large to keep on the work document: a payload document up to
 * FILE_STORAGE_THRESHOLD, and file storage above it.
 *
 * Files hold Convex's JSON encoding of the value. Mutations share a per-
 * transaction file budget with every function they call, so each store or read
 * here checks the remaining budget first.
 */
import {
  convexToJson,
  getConvexSize,
  jsonToConvex,
  type Value,
} from "convex/values";
import type { TransactionMetrics } from "convex/server";
import type { Doc, Id } from "./_generated/dataModel.js";
import type { ActionCtx, MutationCtx } from "./_generated/server.js";
import type { Logger } from "./logging.js";
import {
  FILE_STORAGE_THRESHOLD,
  layoutPayload,
  MAX_DOC_SIZE,
  MAX_FILE_BYTES_PER_TRANSACTION,
  MAX_FILES_PER_TRANSACTION,
  PAYLOAD_DOC_OVERHEAD,
  type Placement,
} from "./shared.js";

export function encodeValue(value: Value): Blob {
  return new Blob([JSON.stringify(convexToJson(value))], {
    type: "application/json",
  });
}

export async function decodeValue(blob: Blob): Promise<Value> {
  return jsonToConvex(JSON.parse(await blob.text()));
}

/** File storage left in the current transaction. */
export class FileBudget {
  constructor(
    public files: number,
    public bytes: number,
  ) {}
  /** Synchronous, so concurrent callers in one transaction can't overcommit. */
  reserve(files: number, bytes: number): boolean {
    if (files > this.files || bytes > this.bytes) return false;
    this.files -= files;
    this.bytes -= bytes;
    return true;
  }
}

async function remaining(
  ctx: MutationCtx,
): Promise<Partial<TransactionMetrics>> {
  return await ctx.meta.getTransactionMetrics();
}

export async function fileWriteBudget(ctx: MutationCtx) {
  const metrics = await remaining(ctx);
  return new FileBudget(
    metrics.filesWritten?.remaining ?? MAX_FILES_PER_TRANSACTION,
    metrics.fileWriteBytes?.remaining ?? MAX_FILE_BYTES_PER_TRANSACTION,
  );
}

export async function fileReadBudget(ctx: MutationCtx) {
  const metrics = await remaining(ctx);
  return new FileBudget(
    metrics.filesRead?.remaining ?? MAX_FILES_PER_TRANSACTION,
    metrics.fileReadBytes?.remaining ?? MAX_FILE_BYTES_PER_TRANSACTION,
  );
}

/** convex < 1.48 has no `ctx.storage.store` in mutations. */
function mutationsCanStoreFiles(ctx: MutationCtx) {
  return typeof (ctx.storage as { store?: unknown }).store === "function";
}

/** A job's args and context, laid out and encoded, but not yet written. */
export type PreparedPayload = {
  fnArgs: Record<string, Value>;
  context: Value | undefined;
  layout: { args: Placement; context: Placement };
  argsSize: number;
  contextSize: number;
  argsBlob?: Blob;
  contextBlob?: Blob;
};

/** Lays out a job's payload and encodes the parts that go to files. */
export function preparePayload(
  fnName: string,
  fnArgs: Record<string, Value>,
  context: Value | undefined,
): PreparedPayload {
  const argsSize = getConvexSize(fnArgs);
  const contextSize = context === undefined ? 0 : getConvexSize(context);
  const layout = layoutPayload(argsSize, contextSize);
  const encode = (what: string, value: Value, size: number) => {
    const blob = encodeValue(value);
    if (blob.size > MAX_FILE_BYTES_PER_TRANSACTION) {
      throw new Error(
        `${what} for function ${fnName} too large: ${size} bytes, ${blob.size} bytes encoded (max: ${MAX_FILE_BYTES_PER_TRANSACTION} bytes encoded)`,
      );
    }
    return blob;
  };
  return {
    fnArgs,
    context,
    layout,
    argsSize,
    contextSize,
    argsBlob:
      layout.args === "file"
        ? encode("Function arguments", fnArgs, argsSize)
        : undefined,
    contextBlob:
      layout.context === "file" && context !== undefined
        ? encode("OnComplete context", context, contextSize)
        : undefined,
  };
}

function blobsOf(payload: PreparedPayload): Blob[] {
  return [payload.argsBlob, payload.contextBlob].filter(
    (b): b is Blob => b !== undefined,
  );
}

/**
 * Checks that this transaction can store every file these payloads need, so a
 * batch fails up front with an explanation instead of partway through.
 */
export async function assertCanStorePayloads(
  ctx: MutationCtx,
  fnName: string,
  payloads: PreparedPayload[],
) {
  const blobs = payloads.flatMap(blobsOf);
  if (blobs.length === 0) return;
  if (!mutationsCanStoreFiles(ctx)) {
    const large = payloads.find((p) => p.argsBlob) ?? payloads[0];
    const [what, size] = large.argsBlob
      ? ["Function arguments", large.argsSize]
      : ["OnComplete context", large.contextSize];
    throw new Error(
      `${what} for function ${fnName} too large: ${size} bytes (max: ${MAX_DOC_SIZE} bytes). Upgrade convex to 1.48 or later to store larger values in file storage.`,
    );
  }
  const bytes = blobs.reduce((sum, b) => sum + b.size, 0);
  const budget = await fileWriteBudget(ctx);
  if (!budget.reserve(blobs.length, bytes)) {
    throw new Error(
      `Not enough file storage left in this transaction to enqueue ${fnName}: ` +
        `${payloads.length} job(s) need ${blobs.length} file(s) and ${bytes} bytes, ` +
        `but only ${budget.files} file(s) and ${budget.bytes} bytes are left. ` +
        `A mutation can store at most ${MAX_FILES_PER_TRANSACTION} files and ` +
        `${MAX_FILE_BYTES_PER_TRANSACTION} bytes, including files stored by the ` +
        `functions it calls. Enqueue jobs with args or context over ` +
        `${FILE_STORAGE_THRESHOLD} bytes from an action, or spread them over ` +
        `several mutations.`,
    );
  }
}

/** Where a job's args and context are stored, as work document fields. */
export type PayloadFields = Pick<
  Doc<"work">,
  "fnArgs" | "payloadId" | "payloadSize" | "argsFileId" | "contextFileId"
> & {
  /** Context to keep on the work document's onComplete. */
  context?: Value;
};

/** Writes a prepared payload. Call assertCanStorePayloads first. */
export async function writePayload(
  ctx: MutationCtx,
  payload: PreparedPayload,
): Promise<PayloadFields> {
  const { layout } = payload;
  const fields: PayloadFields = {};
  const doc: { args?: Record<string, Value>; context?: Value } = {};
  let docSize = PAYLOAD_DOC_OVERHEAD;
  const [argsFileId, contextFileId] = await Promise.all([
    payload.argsBlob && ctx.storage.store(payload.argsBlob),
    payload.contextBlob && ctx.storage.store(payload.contextBlob),
  ]);
  if (layout.args === "inline") {
    fields.fnArgs = payload.fnArgs;
  } else if (layout.args === "doc") {
    doc.args = payload.fnArgs;
    docSize += payload.argsSize;
  } else {
    fields.argsFileId = argsFileId;
  }
  if (payload.context !== undefined) {
    if (layout.context === "inline") {
      fields.context = payload.context;
    } else if (layout.context === "doc") {
      doc.context = payload.context;
      docSize += payload.contextSize;
    } else {
      fields.contextFileId = contextFileId;
    }
  }
  if (doc.args !== undefined || doc.context !== undefined) {
    fields.payloadId = await ctx.db.insert("payload", doc);
    fields.payloadSize = docSize;
  }
  return fields;
}

type Args = Record<string, unknown>;
type ArgsRefs = {
  fnArgs?: Args;
  payloadId?: Id<"payload">;
  argsFileId?: Id<"_storage">;
};

/** Reads a job's args in a mutation. */
export async function readArgsInMutation(
  ctx: MutationCtx,
  refs: ArgsRefs,
): Promise<Args> {
  if (refs.fnArgs !== undefined) return refs.fnArgs;
  if (refs.argsFileId !== undefined) {
    return (await readFile(ctx, refs.argsFileId)) as Args;
  }
  if (refs.payloadId === undefined) throw new Error("Work has no args");
  const payload = await ctx.db.get("payload", refs.payloadId);
  if (payload?.args === undefined) {
    throw new Error(`Payload ${refs.payloadId} is missing its args`);
  }
  return payload.args;
}

/** Reads a job's args in an action. */
export async function readArgsInAction(
  ctx: ActionCtx,
  refs: ArgsRefs,
  readPayloadArgs: (payloadId: Id<"payload">) => Promise<Args>,
): Promise<Args> {
  if (refs.fnArgs !== undefined) return refs.fnArgs;
  if (refs.argsFileId !== undefined) {
    return (await readFile(ctx, refs.argsFileId)) as Args;
  }
  if (refs.payloadId === undefined) throw new Error("Work has no args");
  return await readPayloadArgs(refs.payloadId);
}

/** Reads and decodes a file. Throws if it's gone. */
export async function readFile(
  ctx: MutationCtx | ActionCtx,
  fileId: Id<"_storage">,
): Promise<Value> {
  const stored = await readFileIfExists(ctx, fileId);
  if (stored === null) throw new Error(`Payload file ${fileId} is missing`);
  return stored.value;
}

export async function readFileIfExists(
  ctx: MutationCtx | ActionCtx,
  fileId: Id<"_storage">,
): Promise<{ value: Value } | null> {
  const blob = await ctx.storage.get(fileId);
  return blob === null ? null : { value: await decodeValue(blob) };
}

/** The stored size of each file, or null if it's gone. */
export async function fileSizes(
  ctx: MutationCtx,
  fileIds: Id<"_storage">[],
): Promise<(number | null)[]> {
  return await Promise.all(
    fileIds.map(
      async (id) => (await ctx.db.system.get("_storage", id))?.size ?? null,
    ),
  );
}

/** Deletes a file if it still exists. */
export async function deleteFile(ctx: MutationCtx, fileId: Id<"_storage">) {
  if (await ctx.db.system.get("_storage", fileId)) {
    await ctx.storage.delete(fileId);
  }
}

/**
 * Deletes everything a job stored outside its work document. `keepContextFile`
 * leaves the context file for whoever it was handed to.
 */
export async function deletePayload(
  ctx: MutationCtx,
  console: Pick<Logger, "warn">,
  work: Pick<Doc<"work">, "_id" | "payloadId" | "argsFileId" | "contextFileId">,
  { keepContextFile = false }: { keepContextFile?: boolean } = {},
) {
  if (work.payloadId) {
    // Deleting a nonexistent doc throws; cleanup must not fail the caller.
    try {
      await ctx.db.delete("payload", work.payloadId);
    } catch (e) {
      console.warn(`[payload] couldn't delete payload for ${work._id}: ${e}`);
    }
  }
  if (work.argsFileId) await deleteFile(ctx, work.argsFileId);
  if (work.contextFileId && !keepContextFile) {
    await deleteFile(ctx, work.contextFileId);
  }
}

/**
 * Stores a success value over FILE_STORAGE_THRESHOLD in a file, so it isn't
 * written into a scheduled function's arguments. Returns the file, or
 * undefined to pass the value inline: it's small, or this transaction can't
 * store it.
 */
export async function spillReturnValue(
  ctx: MutationCtx,
  console: Logger,
  returnValue: Value,
): Promise<Id<"_storage"> | undefined> {
  if (!mutationsCanStoreFiles(ctx)) return undefined;
  if (getConvexSize(returnValue) <= FILE_STORAGE_THRESHOLD) return undefined;
  const blob = encodeValue(returnValue);
  const budget = await fileWriteBudget(ctx);
  if (!budget.reserve(1, blob.size)) {
    console.warn(
      `[payload] no file storage left for a ${blob.size} byte return value, passing it inline`,
    );
    return undefined;
  }
  try {
    return await ctx.storage.store(blob);
  } catch (e) {
    console.warn(
      `[payload] couldn't store a return value, passing it inline`,
      e,
    );
    return undefined;
  }
}

/** spillReturnValue for actions, which have no file budget. */
export async function spillReturnValueInAction(
  ctx: ActionCtx,
  console: Logger,
  returnValue: Value,
): Promise<Id<"_storage"> | undefined> {
  if (getConvexSize(returnValue) <= FILE_STORAGE_THRESHOLD) return undefined;
  try {
    return await ctx.storage.store(encodeValue(returnValue));
  } catch (e) {
    console.warn(
      `[payload] couldn't store a return value, passing it inline`,
      e,
    );
    return undefined;
  }
}

// eslint-disable-next-line @typescript-eslint/no-unused-vars
const console = "THIS IS A REMINDER TO USE createLogger";
