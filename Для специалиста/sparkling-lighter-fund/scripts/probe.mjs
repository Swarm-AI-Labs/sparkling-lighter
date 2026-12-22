#!/usr/bin/env node
import { pathToFileURL } from 'node:url'

const network = process.env.SPARKLING_NETWORK ?? 'testnet'
if (!['mainnet','testnet'].includes(network)) throw new Error('Invalid SPARKLING_NETWORK')
const endpoint = network === 'mainnet' ? 'wss://mainnet.zklighter.elliot.ai/stream' : 'wss://api.testnet.lighter.xyz/stream'
export const feeds = Object.freeze([
  'account_all', 'user_stats', 'account_all_trades', ...(network === 'mainnet' ? ['account_aggregated_trades'] : [])
])

// Return metadata only. Never include remote error bodies or raw events in output.
export function probe(index, Socket = globalThis.WebSocket, timeoutMs = 12000) {
  if (typeof index !== 'string' || !/^(0|[1-9][0-9]*)$/.test(index)
      || !Number.isSafeInteger(Number(index))) {
    throw new Error('Expected one public numeric account index')
  }
  if (!Socket) throw new Error('Use Node.js 22.4 or newer')
  return new Promise(resolve => {
    const started = Date.now()
    const socket = new Socket(endpoint)
    const acknowledged = new Map()
    let finished = false
    const timer = setTimeout(() => finish('timeout'), timeoutMs)
    function finish(status) {
      if (finished) return
      finished = true
      clearTimeout(timer)
      const pending = feeds.filter(feed => !acknowledged.has(feed))
      resolve({ status, acknowledgedMs: Object.fromEntries(acknowledged), pending })
      socket.close()
    }
    function send(message) {
      try { socket.send(JSON.stringify(message)) }
      catch { finish('send_failed') }
    }
    socket.onopen = () => {
      for (const feed of feeds) {
        if (finished) return
        send({ type: 'subscribe', channel: feed + '/' + index })
      }
    }
    socket.onmessage = ({ data }) => {
      if (finished) return
      let msg
      try { msg = JSON.parse(data) }
      catch { return finish('invalid_json') }
      if (msg?.type === 'ping') return send({ type: 'pong' })
      if (msg?.type === 'shutdown') return finish('shutdown')
      if (msg?.type === 'error' || msg?.error) return finish('server_error')
      for (const feed of feeds) {
        if (msg?.type !== 'subscribed/' + feed || msg.channel !== feed + ':' + index) continue
        if (!acknowledged.has(feed)) acknowledged.set(feed, Date.now() - started)
        if (acknowledged.size === feeds.length) finish('ok')
        return
      }
    }
    socket.onerror = () => finish('connection_error')
    socket.onclose = () => finish('disconnected')
  })
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  try {
    if (process.argv.length !== 3) throw new Error('Usage: node probe.mjs ACCOUNT_INDEX')
    const result = await probe(process.argv[2])
    console.log(JSON.stringify(result, null, 2))
    process.exitCode = result.status === 'ok' ? 0 : 1
  } catch (error) {
    console.error(error.message)
    process.exitCode = 2
  }
}
