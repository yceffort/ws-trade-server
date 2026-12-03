// 체결을 구독하고 1초마다 받은 건수, 마지막 message-id 번호, 빠진 번호 수를 찍는다.
// 사용: node examples/watch-seq.js [ws://127.0.0.1:8080/ws] [초] [topic...]
import { randomUUID } from 'node:crypto'

const [url = 'ws://127.0.0.1:8080/ws', limit = '9', ...rest] = process.argv.slice(2)
const seconds = Number(limit)
if (!Number.isFinite(seconds) || seconds <= 0) throw new Error('관찰할 초는 양수여야 한다')
const topics = rest.length ? rest : ['/topic/v1/kr/stock/trade/A005930']
const frame = (command, headers) =>
  `${command}\n${Object.entries(headers)
    .map(([k, v]) => `${k}:${v}`)
    .join('\n')}\n\n\0`

let [inSecond, received, last, second] = [0, 0, 0, 0]
const socket = new WebSocket(url, ['v12.stomp'])
socket.onopen = () => {
  socket.send(frame('CONNECT', { 'accept-version': '1.2', 'heart-beat': '5000,5000', 'connection-id': randomUUID() }))
  topics.forEach((destination, id) =>
    socket.send(frame('SUBSCRIBE', { id, receipt: `${id}-sub_receipt`, destination }))
  )
  // CONNECT에서 5초마다 보내겠다고 한 heartbeat다. 보내지 않으면 --idle-ms를 준 gateway가 연결을 끊는다.
  setInterval(() => socket.send('\n'), 5000)
  setInterval(() => {
    second += 1
    // message-id의 번호는 연결마다 1부터 하나씩 오르므로, 마지막 번호에서 받은 건수를 빼면 빠진 번호의 수다.
    console.log(`${second}초: 1초 동안 ${inSecond}건, 마지막 순번 ${last}, 순번 빠짐 ${last - received}`)
    inSecond = 0
    if (second >= seconds) process.exit(0)
  }, 1000)
}
socket.onmessage = ({ data }) => {
  if (!data.startsWith('MESSAGE\n')) return
  last = Number(/^message-id:.*-(\d+)$/m.exec(data)[1])
  inSecond += 1
  received += 1
}
socket.onclose = ({ code }) => {
  console.log(`연결이 닫혔다: ${code}`)
  process.exit(1)
}
