import { api, type AlertData, type Rule, type RuleState, type Snapshot } from '../api'
import { k1, METRICS, metricValue } from '../data'

export function alertView(snap: Snapshot, { rule, state }: { rule: Rule; state: RuleState }) {
  const name = !rule.enabled ? 'Off' : rule.schedule && !state.active ? 'Waiting' : state.firing ? 'Firing' : snap.stale ? 'Unknown' : 'Clear'
  const value = metricValue(snap, rule.metric, rule.target)
  return {
    state: name,
    color: name === 'Firing' || name === 'Unknown' ? 'var(--del)' : name === 'Clear' ? 'var(--ok)' : 'var(--mute)',
    now: value === null ? '—' : k1(value),
    label: METRICS[rule.metric]?.label ?? rule.metric,
    target: rule.target || 'the cluster',
    limit: `${rule.op === '>' ? 'above' : 'below'} ${k1(rule.threshold)}`,
    failed: state.delivery.filter((d) => d.error).map((d) => `${d.channel} failed: ${d.error}`).join('. '),
  }
}

export const toggleAlert = (rule: Rule, reload: () => void) =>
  api(`/alerts/${encodeURIComponent(rule.id)}`, { method: 'PUT', body: { ...rule, enabled: !rule.enabled } }).then(reload, (e) => alert(e.message))

export const firing = (alerts?: AlertData) => alerts?.rules.filter((r) => r.rule.enabled && r.state.firing).length ?? 0
