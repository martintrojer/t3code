import {
  type NodeId,
  type OrchestrationV2ProviderRef,
  type OrchestrationV2TurnItem,
  type ProviderDriverKind,
  type ThreadId,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Predicate from "effect/Predicate";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";

import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import { makeSubagentConversationArtifacts } from "@t3tools/provider-core/server/subagentProjection";
import { piRecordField as recordField, piRecordString as recordString } from "./rpc.ts";

const MAX_TRANSCRIPT_BYTES = 4 * 1024 * 1024;
const MAX_TRANSCRIPT_LINES = 512;
const MAX_TOOL_OUTPUT_CHARS = 16_000;
const DEFAULT_POLL_INTERVAL = Duration.millis(300);

const decodeJsonLine = Schema.decodeUnknownOption(Schema.fromJsonString(Schema.Unknown));
const utf8Decoder = new TextDecoder("utf-8", { fatal: false });

interface TrackedToolCall {
  readonly nativeItemId: string;
  readonly ordinal: number;
  readonly toolName: string;
  readonly input: unknown;
  readonly startedAt: DateTime.Utc;
}

export type PiSubagentTerminalStatus = "completed" | "failed" | "interrupted";

export interface PiSubagentTranscriptTailer {
  readonly drainAndStop: (terminalStatus: PiSubagentTerminalStatus) => Effect.Effect<void>;
}

function extractTextContent(content: unknown): string {
  if (typeof content === "string") return content;
  if (!Array.isArray(content)) return "";
  const parts: string[] = [];
  for (const block of content) {
    if (!Predicate.isObject(block)) continue;
    if (recordString(block, "type") === "text") {
      const text = recordString(block, "text");
      if (text !== undefined && text.length > 0) parts.push(text);
    }
  }
  return parts.join("\n");
}

function parseEntryTimestamp(entry: unknown, fallback: DateTime.Utc): DateTime.Utc {
  const raw = recordString(entry, "timestamp");
  if (raw === undefined) return fallback;
  return Option.getOrElse(DateTime.make(raw), () => fallback);
}

export const startPiSubagentTranscriptTailer = Effect.fnUntraced(function* (input: {
  readonly driver: ProviderDriverKind;
  readonly sessionFile: string;
  readonly childThreadId: ThreadId;
  readonly parentThreadId: ThreadId;
  readonly rootNodeId: NodeId;
  readonly idAllocator: IdAllocator.IdAllocatorV2["Service"];
  readonly fileSystem: FileSystem.FileSystem;
  readonly scope: Scope.Scope;
  readonly emit: (event: ProviderAdapter.ProviderAdapterV2Event) => Effect.Effect<void>;
  readonly pollInterval?: Duration.Input | undefined;
}) {
  const {
    driver,
    sessionFile,
    childThreadId,
    parentThreadId,
    rootNodeId,
    idAllocator,
    fileSystem,
  } = input;
  const permit = yield* Semaphore.make(1);
  const toolCalls = new Map<string, TrackedToolCall>();
  let byteOffset = 0;
  let lineCount = 0;
  let nextOrdinal = 1;
  let settled = false;

  const ref = (nativeId: string): OrchestrationV2ProviderRef => ({
    driver,
    nativeId,
    strength: "strong",
  });

  const emitConversationMessage = (
    nativeItemId: string,
    role: "user" | "assistant",
    text: string,
    now: DateTime.Utc,
  ) => {
    const ordinal = nextOrdinal++;
    const artifacts = makeSubagentConversationArtifacts({
      messageId: idAllocator.derive.messageFromProviderItem({ driver, nativeItemId }),
      turnItemId: idAllocator.derive.turnItemFromProviderItem({ driver, nativeItemId }),
      threadId: childThreadId,
      ...(role === "user" ? { senderThreadId: parentThreadId } : {}),
      rootNodeId,
      providerThreadId: null,
      providerTurnId: null,
      nativeItemRef: ref(nativeItemId),
      role,
      text,
      ordinal,
      now,
    });
    return Effect.all(
      [
        input.emit({ type: "message.updated", driver, message: artifacts.message }),
        input.emit({ type: "turn_item.updated", driver, turnItem: artifacts.turnItem }),
      ],
      { discard: true },
    );
  };

  const emitChildTurnItem = (turnItem: OrchestrationV2TurnItem) =>
    input.emit({ type: "turn_item.updated", driver, turnItem });

  const processLine = Effect.fnUntraced(function* (line: string, lineIndex: number) {
    const parsed = Option.getOrUndefined(decodeJsonLine(line));
    if (!Predicate.isObject(parsed) || recordString(parsed, "type") !== "message") return;
    const message = recordField(parsed, "message");
    if (!Predicate.isObject(message)) return;
    const role = recordString(message, "role");
    const entryId = recordString(parsed, "id") ?? `line-${lineIndex}`;
    const now = parseEntryTimestamp(parsed, yield* DateTime.now);

    if (role === "user") {
      const text = extractTextContent(recordField(message, "content")).trim();
      if (text.length === 0) return;
      yield* emitConversationMessage(`${childThreadId}:user:${entryId}`, "user", text, now);
      return;
    }

    if (role === "assistant") {
      const content = recordField(message, "content");
      if (typeof content === "string") {
        const text = content.trim();
        if (text.length > 0) {
          yield* emitConversationMessage(
            `${childThreadId}:assistant:${entryId}`,
            "assistant",
            text,
            now,
          );
        }
        return;
      }
      if (!Array.isArray(content)) return;
      for (const [blockIndex, block] of content.entries()) {
        if (!Predicate.isObject(block)) continue;
        const blockType = recordString(block, "type");
        if (blockType === "thinking") {
          const thinking = recordString(block, "thinking")?.trim() ?? "";
          if (thinking.length === 0) continue;
          const nativeItemId = `${childThreadId}:thinking:${entryId}:${blockIndex}`;
          yield* emitChildTurnItem({
            id: idAllocator.derive.turnItemFromProviderItem({ driver, nativeItemId }),
            threadId: childThreadId,
            runId: null,
            nodeId: rootNodeId,
            providerThreadId: null,
            providerTurnId: null,
            nativeItemRef: ref(nativeItemId),
            parentItemId: null,
            ordinal: nextOrdinal++,
            status: "completed",
            title: null,
            startedAt: now,
            completedAt: now,
            updatedAt: now,
            type: "reasoning",
            text: thinking,
            streaming: false,
          });
        } else if (blockType === "toolCall") {
          const toolCallId = recordString(block, "id") ?? `${entryId}:${blockIndex}`;
          const toolName = recordString(block, "name") ?? "tool";
          const toolInput = recordField(block, "arguments");
          const nativeItemId = `${childThreadId}:tool:${toolCallId}`;
          const ordinal = nextOrdinal++;
          toolCalls.set(toolCallId, {
            nativeItemId,
            ordinal,
            toolName,
            input: toolInput,
            startedAt: now,
          });
          yield* emitChildTurnItem({
            id: idAllocator.derive.turnItemFromProviderItem({ driver, nativeItemId }),
            threadId: childThreadId,
            runId: null,
            nodeId: rootNodeId,
            providerThreadId: null,
            providerTurnId: null,
            nativeItemRef: ref(nativeItemId),
            parentItemId: null,
            ordinal,
            status: "running",
            title: toolName,
            startedAt: now,
            completedAt: null,
            updatedAt: now,
            type: "dynamic_tool",
            toolName,
            input: toolInput ?? {},
          });
        } else if (blockType === "text") {
          const text = recordString(block, "text")?.trim() ?? "";
          if (text.length === 0) continue;
          yield* emitConversationMessage(
            `${childThreadId}:assistant:${entryId}:${blockIndex}`,
            "assistant",
            text,
            now,
          );
        }
      }
      return;
    }

    if (role === "toolResult") {
      const toolCallId = recordString(message, "toolCallId") ?? entryId;
      const tracked = toolCalls.get(toolCallId);
      const nativeItemId = tracked?.nativeItemId ?? `${childThreadId}:tool:${toolCallId}`;
      const ordinal = tracked?.ordinal ?? nextOrdinal++;
      const toolName = tracked?.toolName ?? recordString(message, "toolName") ?? "tool";
      const isError = recordField(message, "isError") === true;
      const rawOutput = extractTextContent(recordField(message, "content"));
      const output =
        rawOutput.length > MAX_TOOL_OUTPUT_CHARS
          ? rawOutput.slice(0, MAX_TOOL_OUTPUT_CHARS)
          : rawOutput;
      toolCalls.delete(toolCallId);
      yield* emitChildTurnItem({
        id: idAllocator.derive.turnItemFromProviderItem({ driver, nativeItemId }),
        threadId: childThreadId,
        runId: null,
        nodeId: rootNodeId,
        providerThreadId: null,
        providerTurnId: null,
        nativeItemRef: ref(nativeItemId),
        parentItemId: null,
        ordinal,
        status: isError ? "failed" : "completed",
        title: toolName,
        startedAt: tracked?.startedAt ?? now,
        completedAt: now,
        updatedAt: now,
        type: "dynamic_tool",
        toolName,
        input: tracked?.input ?? {},
        ...(output.length > 0 ? { output } : {}),
      });
    }
  });

  // Uninterruptible so Fiber.interrupt during drainAndStop cannot cut a chunk in half after advancing byteOffset.
  const pollOnce = permit.withPermits(1)(
    Effect.uninterruptible(
      Effect.gen(function* () {
        if (lineCount >= MAX_TRANSCRIPT_LINES || byteOffset >= MAX_TRANSCRIPT_BYTES) return;
        const stat = yield* fileSystem
          .stat(sessionFile)
          .pipe(Effect.orElseSucceed(() => undefined));
        if (stat === undefined || stat.type !== "File") return;
        const fileSize = Number(stat.size);
        if (fileSize < byteOffset) byteOffset = 0;
        if (fileSize <= byteOffset) return;
        const bytes = yield* fileSystem
          .readFile(sessionFile)
          .pipe(Effect.orElseSucceed(() => undefined));
        if (bytes === undefined || bytes.byteLength <= byteOffset) return;
        const cappedEnd = Math.min(bytes.byteLength, MAX_TRANSCRIPT_BYTES);
        // Only consume through the last complete newline so partial writes wait for the next tick.
        let lastNewline = -1;
        for (let i = cappedEnd - 1; i >= byteOffset; i -= 1) {
          if (bytes[i] === 0x0a) {
            lastNewline = i;
            break;
          }
        }
        if (lastNewline < byteOffset) {
          if (cappedEnd >= MAX_TRANSCRIPT_BYTES) byteOffset = MAX_TRANSCRIPT_BYTES;
          return;
        }
        const chunk = utf8Decoder.decode(bytes.subarray(byteOffset, lastNewline + 1));
        byteOffset = lastNewline + 1;
        for (const line of chunk.split("\n")) {
          if (lineCount >= MAX_TRANSCRIPT_LINES) break;
          const trimmed = line.trim();
          if (trimmed.length === 0) continue;
          lineCount += 1;
          yield* processLine(trimmed, lineCount);
        }
      }),
    ),
  );

  const settleOpenToolCalls = Effect.fnUntraced(function* (
    terminalStatus: PiSubagentTerminalStatus,
  ) {
    if (toolCalls.size === 0) return;
    const now = yield* DateTime.now;
    const itemStatus = terminalStatus === "interrupted" ? "interrupted" : "failed";
    const open = [...toolCalls.values()];
    toolCalls.clear();
    for (const tracked of open) {
      yield* emitChildTurnItem({
        id: idAllocator.derive.turnItemFromProviderItem({
          driver,
          nativeItemId: tracked.nativeItemId,
        }),
        threadId: childThreadId,
        runId: null,
        nodeId: rootNodeId,
        providerThreadId: null,
        providerTurnId: null,
        nativeItemRef: ref(tracked.nativeItemId),
        parentItemId: null,
        ordinal: tracked.ordinal,
        status: itemStatus,
        title: tracked.toolName,
        startedAt: tracked.startedAt,
        completedAt: now,
        updatedAt: now,
        type: "dynamic_tool",
        toolName: tracked.toolName,
        input: tracked.input ?? {},
      });
    }
  });

  const pollInterval = input.pollInterval ?? DEFAULT_POLL_INTERVAL;
  const pollFiber = yield* pollOnce.pipe(
    Effect.repeat(Schedule.spaced(pollInterval)),
    Effect.forkIn(input.scope),
  );

  return {
    drainAndStop: Effect.fnUntraced(function* (terminalStatus: PiSubagentTerminalStatus) {
      if (settled) return;
      settled = true;
      yield* Fiber.interrupt(pollFiber).pipe(Effect.ignore);
      yield* pollOnce;
      yield* settleOpenToolCalls(terminalStatus);
    }, Effect.uninterruptible),
  } satisfies PiSubagentTranscriptTailer;
});
