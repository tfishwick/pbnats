// Watch a JetStream KV bucket served by kvsse.Handler: a live map of key -> decoded value.
import { fromBinary, fromJsonString, type DescMessage, type MessageShape } from "@bufbuild/protobuf"
import { WatchEvent_Op, WatchEventSchema } from "./gen/kvwatch/v1/kvwatch_pb"

export type KVState<T> = {
	values: ReadonlyMap<string, T>
	/** The first replay has arrived. Until then `values` is empty. */
	loaded: boolean
	/** The stream is open. While false, EventSource keeps reconnecting and `values` is the last known state. */
	connected: boolean
}

/**
 * Streams the bucket at `url`, decoding each value with `schema`, and calls `onState` with a new
 * state object on every change. Each (re)connect replays every key; the replay replaces `values` in
 * one step when OP_LOADED arrives, so a reconnect never shows a half-filled list and drops keys
 * deleted while disconnected. Returns a function that closes the stream.
 */
export function watchKV<Desc extends DescMessage>(
	url: string,
	schema: Desc,
	onState: (state: KVState<MessageShape<Desc>>) => void,
	init?: EventSourceInit
): () => void {
	type T = MessageShape<Desc>
	let state: KVState<T> = { values: new Map(), loaded: false, connected: false }
	let replay: Map<string, T> | null = null // non-null until this connection's OP_LOADED
	const set = (next: Partial<KVState<T>>) => {
		state = { ...state, ...next }
		onState(state)
	}

	const es = new EventSource(url, init)
	es.onopen = () => {
		replay = new Map()
		set({ connected: true })
	}
	es.onerror = () => set({ connected: false })
	es.onmessage = msg => {
		const ev = fromJsonString(WatchEventSchema, msg.data)
		if (ev.op === WatchEvent_Op.LOADED) {
			set({ values: replay ?? new Map(), loaded: true })
			replay = null
			return
		}
		if (replay) {
			if (ev.op === WatchEvent_Op.PUT) replay.set(ev.key, fromBinary(schema, ev.value))
			else replay.delete(ev.key)
			return
		}
		const values = new Map(state.values)
		if (ev.op === WatchEvent_Op.PUT) values.set(ev.key, fromBinary(schema, ev.value))
		else values.delete(ev.key)
		set({ values })
	}
	return () => es.close()
}
