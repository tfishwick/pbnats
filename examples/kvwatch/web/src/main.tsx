import { createRoot } from "react-dom/client"
import { Feed_Status, FeedSchema } from "./gen/demo/v1/demo_pb"
import { useKVWatch } from "./useKVWatch"

function App() {
	const { values, loaded, connected } = useKVWatch("/watch/feeds", FeedSchema)
	const feeds = [...values.values()].sort((a, b) => a.name.localeCompare(b.name))
	return (
		<main>
			<h1>
				FEEDS <span className={connected ? "badge on" : "badge off"}>{connected ? "live" : "reconnecting"}</span>
			</h1>
			{!loaded ? (
				<p>Loading…</p>
			) : (
				<table>
					<thead>
						<tr>
							<th>Feed</th>
							<th>Status</th>
							<th>Msgs/s</th>
							<th>Updated</th>
						</tr>
					</thead>
					<tbody>
						{feeds.map(f => (
							<tr key={f.name}>
								<td>{f.name}</td>
								<td className={Feed_Status[f.status].toLowerCase()}>{Feed_Status[f.status]}</td>
								<td>{f.msgsPerSec.toLocaleString()}</td>
								<td>{new Date(Number(f.updatedAt)).toLocaleTimeString()}</td>
							</tr>
						))}
					</tbody>
				</table>
			)}
		</main>
	)
}

createRoot(document.getElementById("root")!).render(<App />)
