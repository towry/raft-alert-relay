const repoPattern = /^[a-z0-9-]+\/[a-z0-9_.-]+$/i;
const channelPattern = /^#[a-z0-9][a-z0-9_-]*$/i;
const targetPattern = /^(#[a-z0-9][a-z0-9_-]*)(?::([a-f0-9]{8}|#[1-9][0-9]*))?$/i;
const prEvent = 'pull_request.merged';
const ciEvent = 'workflow_run.completed';

export function isRecord(value) {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

export function normalizeRepo(value) {
  return typeof value === 'string' && value.length <= 140 && value.trim() === value && repoPattern.test(value) &&
    !value.endsWith('/.') && !value.endsWith('/..') ? value.toLowerCase() : null;
}

export function normalizeChannel(value) {
  return typeof value === 'string' && value.length <= 100 && value.trim() === value && channelPattern.test(value)
    ? value.toLowerCase() : null;
}

export function parseTarget(value) {
  if (typeof value !== 'string' || value.length > 120) return null;
  const match = targetPattern.exec(value);
  if (match?.[0] !== value) return null;
  const channel = normalizeChannel(match[1]);
  if (!channel) return null;
  const target = value.toLowerCase();
  if (!match[2]?.startsWith('#')) return { target, channel };
  const taskNumber = Number(match[2].slice(1));
  return positiveInteger(taskNumber) ? { target, channel, taskNumber } : null;
}

function positiveInteger(value) {
  return Number.isSafeInteger(value) && value > 0;
}

function filterText(value) {
  return typeof value === 'string' && value.length > 0 && value.length <= 256 &&
    value.trim() === value && !/[\p{C}\p{Zl}\p{Zp}]/u.test(value);
}

export function parseSubscription(input) {
  if (!isRecord(input)) return null;
  const { repo, event, target, branch, pr, workflow, conclusion, ...extra } = input;
  const normalizedRepo = normalizeRepo(repo);
  const destination = parseTarget(target);
  if (Object.keys(extra).length || !normalizedRepo || !destination || ![prEvent, ciEvent].includes(event)) return null;
  if ((branch !== undefined && !filterText(branch)) || (pr !== undefined && !positiveInteger(pr))) return null;
  if (event === prEvent && (workflow !== undefined || conclusion !== undefined)) return null;
  if ((workflow !== undefined && !filterText(workflow)) ||
      (conclusion !== undefined && (!filterText(conclusion) || !/^[a-z_]{1,32}$/.test(conclusion)))) return null;
  return { repo: normalizedRepo, event, target: destination.target, branch, pr, workflow, conclusion };
}

// Use only compact labels and links built from verified repository and numeric IDs.
function label(value) {
  return typeof value === 'string'
    ? value.replace(/[\p{C}\s]+/gu, ' ').trim().slice(0, 250).toWellFormed()
      .replaceAll('@', '＠').replaceAll('#', '＃').replace(/[\x21*_~\x60\[\]<>:\\]/g, '')
    : '';
}

export function readGitHubEvent(type, payload, repo) {
  const { action, pull_request: pr, workflow_run: run } = payload;
  const repoUrl = `https://github.com/${repo}`;
  if (type === 'pull_request' && action === 'closed' && pr?.merged === true && positiveInteger(pr.number)) {
    const base = label(pr.base?.ref);
    return {
      event: prEvent,
      branch: pr.base?.ref,
      prs: [pr.number],
      content: [
        `GitHub · ${repo} · PR #${pr.number} merged`,
        label(pr.title),
        base && `Base branch · ${base}`,
        `${repoUrl}/pull/${pr.number}`,
      ].filter(Boolean).join('\n'),
    };
  }
  if (type === 'workflow_run' && action === 'completed' && positiveInteger(run?.id)) {
    return {
      event: ciEvent,
      branch: run.head_branch,
      prs: Array.isArray(run.pull_requests) && positiveInteger(payload.repository.id)
        ? run.pull_requests
          .filter((entry) => entry?.base?.repo?.id === payload.repository.id)
          .map((entry) => entry.number)
        : [],
      workflow: run.name,
      conclusion: run.conclusion,
      content: [
        `GitHub · ${repo} · Workflow completed`,
        [label(run.name), label(run.conclusion), label(run.head_branch)].filter(Boolean).join(' · '),
        `${repoUrl}/actions/runs/${run.id}`,
      ].filter(Boolean).join('\n'),
    };
  }
  return null;
}

export function matchesEvent(subscription, event) {
  return (subscription.branch === undefined || subscription.branch === event.branch) &&
    (subscription.pr === undefined || event.prs.includes(subscription.pr)) &&
    (subscription.workflow === undefined || subscription.workflow === event.workflow) &&
    (subscription.conclusion === undefined || subscription.conclusion === event.conclusion);
}
