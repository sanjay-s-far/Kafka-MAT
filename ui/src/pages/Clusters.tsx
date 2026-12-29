import { useState } from 'react'
import { usePoll, type Cluster, type Meta, type Snapshot } from '../api'
import { brokerHealth, plural } from '../data'
import { Head } from '../parts'
import { useCopy } from './Schemas'

const json = (type: string, bootstrap: string, extra: Record<string, string> = {}) =>
  JSON.stringify(
    {
      KAFKA_CLUSTERS: [
        { KAFKA_CLUSTER_ID: 'my-cluster', KAFKA_CLUSTER_NAME: 'My cluster', KAFKA_CLUSTER_ENVIRONMENT: 'production', KAFKA_CLUSTER_TYPE: type, KAFKA_BOOTSTRAP_URL: bootstrap, ...extra },
      ],
    },
    null,
    2,
  )
const sasl = (mechanism: string, user: string, secret: string) => ({
  KAFKA_SECURITY_PROTOCOL: 'SASL_SSL',
  KAFKA_SASL_MECHANISM: mechanism,
  KAFKA_SASL_USERNAME: `env:${user}`,
  KAFKA_SASL_PASSWORD: `env:${secret}`,
})

const KINDS = [
  ['Apache Kafka', 'Self-managed', 'For a cluster with SASL, add the security settings your brokers require.', json('apache', 'broker-1:9092,broker-2:9092')],
  ['Google Cloud', 'Managed Service for Kafka', 'Signs in with the pod or VM service account. Grant it roles/managedkafka.client. There is no password to store.', json('gcp', 'bootstrap.CLUSTER.REGION.managedkafka.PROJECT.cloud.goog:9092')],
  ['Confluent Cloud', 'API key and secret', 'Set the API key and secret as environment variables on the server.', json('confluent', 'pkc-xxxxx.region.provider.confluent.cloud:9092', sasl('PLAIN', 'CONFLUENT_KEY', 'CONFLUENT_SECRET'))],
  ['Kafka-compatible', 'Any other service', 'Any service that speaks the Kafka protocol. Adjust the security settings to match it.', json('compatible', 'host:9092', sasl('SCRAM-SHA-512', 'KAFKA_USER', 'KAFKA_PASSWORD'))],
]

export default function Clusters({ meta }: { meta: Meta }) {
  const [kind, setKind] = useState(1)
  const { label, copy } = useCopy()
  const [, , help, snippet] = KINDS[kind]

  return (
    <>
      <Head title="Clusters" sub={`${plural(meta.clusters.length, 'cluster')} configured, checked every ${meta.refreshSecs} seconds. Kafka MAT ${meta.version}.`} />
      {meta.clusters.map((c) => <One key={c.id} cluster={c} />)}
      <section className="card" aria-label="Connect another cluster" style={{ padding: '18px 20px 20px', display: 'flex', flexDirection: 'column', gap: 16 }}>
        <h2>Connect another cluster</h2>
        <div role="group" aria-label="Cluster type" className="kinds">
          {KINDS.map(([name, sub], i) => (
            <button type="button" key={name} className="node" aria-pressed={i === kind} onClick={() => setKind(i)}>
              <span>
                <b>{name}</b>
                <span className="small mute">{sub}</span>
              </span>
            </button>
          ))}
        </div>
        <p style={{ maxWidth: '75ch' }}>
          {help} Add the entry to <span className="mono">KAFKA_CLUSTERS</span> in <span className="mono">configuration.json</span> and restart.
        </p>
        <div className="snippet">
          <button type="button" className="btn" onClick={() => copy(snippet)}>{label}</button>
          <pre className="mono" tabIndex={0}>{snippet}</pre>
        </div>
      </section>
    </>
  )
}

function One({ cluster }: { cluster: Cluster }) {
  const { data: snap, error } = usePoll<Snapshot>(`/clusters/${encodeURIComponent(cluster.id)}/snapshot`)
  const bad = cluster.error ?? (snap && error)
  return (
    <section className="card clip" aria-label={cluster.name}>
      <div style={{ display: 'flex', flexWrap: 'wrap', alignItems: 'baseline', gap: '4px 14px', padding: '16px 20px 10px' }}>
        <h2 style={{ fontSize: 18, lineHeight: '26px' }}>{cluster.name}</h2>
        <span className="grow mute">{cluster.kind === 'demo' ? 'Simulated data' : cluster.bootstrap}</span>
        {snap && cluster.kind !== 'demo' && <span className="mute">{snap.version ? `Kafka ${snap.version}` : 'Kafka version not reported'}</span>}
        <b style={{ color: bad ? 'var(--del)' : snap ? 'var(--ok)' : 'var(--mute)' }}>{bad ? 'Not reachable' : snap ? 'Connected' : 'Connecting'}</b>
      </div>
      {bad && <p className="empty-note error">{bad}</p>}
      {snap && (
        <div className="scroll">
          <table className="t" style={{ minWidth: 560 }}>
            <thead>
              <tr>
                <th scope="col" style={{ width: '22%' }}>Broker</th>
                <th scope="col" style={{ width: '20%' }}>Role</th>
                <th scope="col" className="r" style={{ width: '18%' }}>Partitions led</th>
                <th scope="col" className="r" style={{ width: '18%' }}>Copies held</th>
                <th scope="col" style={{ width: '22%' }}>Health</th>
              </tr>
            </thead>
            <tbody>
              {snap.brokers.map((b) => {
                const h = brokerHealth(snap, b.id)
                return (
                  <tr key={b.id} title={`${b.host}:${b.port}`}>
                    <th scope="row" className="mono">broker-{b.id}</th>
                    <td className="mute">{snap.controller === null ? 'Broker' : snap.controller === b.id ? 'Controller' : 'Follower'}</td>
                    <td className="r num">{h.led}</td>
                    <td className="r num">{h.held}</td>
                    <td><b style={{ color: bad || h.behind ? 'var(--del)' : 'var(--ok)' }}>{bad ? 'Unknown' : h.behind ? `${plural(h.behind, 'replica')} behind` : 'In sync'}</b></td>
                  </tr>
                )
              })}
            </tbody>
          </table>
        </div>
      )}
    </section>
  )
}
