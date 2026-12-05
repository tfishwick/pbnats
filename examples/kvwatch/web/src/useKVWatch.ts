import type { DescMessage, MessageShape } from "@bufbuild/protobuf"
import { useEffect, useState } from "react"
import { watchKV, type KVState } from "./kvwatch"

/** React hook over watchKV: re-renders on every change and closes the stream on unmount. */
export function useKVWatch<Desc extends DescMessage>(url: string, schema: Desc): KVState<MessageShape<Desc>> {
	const [state, setState] = useState<KVState<MessageShape<Desc>>>({
		values: new Map(),
		loaded: false,
		connected: false,
	})
	useEffect(() => watchKV(url, schema, setState), [url, schema])
	return state
}
