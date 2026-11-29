export type TerminalTarget =
  | { type: 'service'; id: string | null }
  | { type: 'shell' }
  | { type: 'remote'; connectionId: string; terminalId: string; label?: string }
export type ServiceStatus = 'starting' | 'started' | 'stopping' | 'stopped' | 'failed'
export interface ServiceInfo {
  runId: number
  status: ServiceStatus
  pid: number | null
  url: string | null
  reachable: boolean
  error: string | null
}
export interface RemoteTerminalInfo {
  id: string
  name: string
  url: string
}
export type TerminalOutput =
  | { type: 'output'; data: string; sequence: number }
  | { type: 'reset'; runId: number }
