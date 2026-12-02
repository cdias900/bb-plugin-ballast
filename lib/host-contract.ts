import { defineRpcContract } from "@get-bb/plugin-sdk";
import { z } from "zod";
import {
  candidateSchema,
  memorySampleSchema,
  processSchema,
  reliefResultSchema,
} from "./contract";

export const rateCursorSchema = z
  .object({
    atMs: z.number(),
    swapInPages: z.number(),
    swapOutPages: z.number(),
    pageSize: z.number(),
  })
  .strict();

export const hostRelieveConfigSchema = z
  .object({
    protectedPorts: z.array(z.number()),
    exemptPatterns: z.array(z.string()),
    idleSeconds: z.number(),
    protectedThreadIds: z.array(z.string()),
  })
  .strict();

export const hostContract = defineRpcContract({
  sample: {
    input: z.object({ cursor: rateCursorSchema.nullable() }).strict(),
    output: z.object({ sample: memorySampleSchema, cursor: rateCursorSchema }),
    experimental_retryable: true,
  },
  processes: {
    input: z.object({}).strict(),
    output: z.object({
      rows: z.array(processSchema),
      selfPids: z.array(z.number()),
      platform: z.string(),
      hostname: z.string(),
    }),
    experimental_retryable: true,
  },
  terminate: {
    input: z
      .object({
        candidates: z.array(candidateSchema).max(100),
        config: hostRelieveConfigSchema,
        dryRun: z.boolean(),
      })
      .strict(),
    output: reliefResultSchema,
  },
});
