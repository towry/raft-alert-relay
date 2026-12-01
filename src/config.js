export function required(name, pattern) {
  const value = process.env[name]?.trim();
  if (!value || (pattern && !pattern.test(value))) throw new Error(`Set a valid ${name}`);
  return value;
}

export function raftConfig() {
  let serverUrl;
  try {
    const url = new URL(required('RAFT_SERVER_URL'));
    if (url.protocol !== 'https:' || url.username || url.password || url.search || url.hash ||
        url.pathname !== '/') throw new Error();
    serverUrl = url.origin;
  } catch {
    throw new Error('Set RAFT_SERVER_URL to an HTTPS origin');
  }
  return { serverUrl, credential: required('RAFT_AGENT_CREDENTIAL', /^sk_agent_/) };
}
