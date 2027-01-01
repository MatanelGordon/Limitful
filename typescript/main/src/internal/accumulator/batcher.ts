import type {
  AccumulatorEvent,
  AccumulatorSnapshot,
  BatchFunction,
  FlushError,
} from "../../async-accumulator.js";
import type { CallOptions, CloseOptions } from "../../controller.js";
import type { CloseError } from "../../errors.js";
import type { LimitfulPromise } from "../../result.js";
import type { EventHub } from "../event-hub.js";
import type { Owner } from "../options.js";
import type { ItemOutcome } from "./items.js";
import type { AccumulatorSettings } from "./options.js";

/** Placeholder until ticket 07 lands. Nothing exports the accumulator yet. */
export declare class Batcher {
  constructor(
    batch: BatchFunction<object, unknown, object>,
    settings: AccumulatorSettings,
    owner: Owner,
  );
  readonly events: EventHub<AccumulatorEvent>;
  submit(
    input: object,
    options?: Pick<CallOptions, "id" | "signal">,
  ): LimitfulPromise<unknown, Extract<ItemOutcome, { ok: false }>["error"]>;
  flush(signal?: AbortSignal): LimitfulPromise<void, FlushError>;
  snapshot(): AccumulatorSnapshot;
  close(options?: CloseOptions): LimitfulPromise<void, CloseError>;
}
