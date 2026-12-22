import CoreBluetooth
import SwiftUI

// Known GATT layout for bluey/examples/gatt-test.rs, which has to match:
//   180D  2A37 notify: [0x00, bpm], bpm cycles 60...99, once a second
//   B1E70001  primary, includes B1E70010
//     B1E70002 read: "bluey-read"
//     B1E70003 read/write: echoes last write (starts "initial"), long values OK; 2901 "Echo value"
//     B1E70004 write without response: stored in B1E70003
//     B1E70005 notify: UInt32 LE counter from 0 per subscription, 5 a second
//     B1E70006 indicate: same counter, once a second
//     B1E70007 read/write: always fails (read not permitted / write not permitted)
//   B1E70020  primary
//     B1E70021 read: the PSM of an L2CAP channel, as UInt16 LE, which iOS chooses. The first
//       byte sent to the channel says what it does:
//         "e": echoes everything that follows
//         "s": sends 100000 bytes, counting up from 0 and wrapping after 250, then closes
//         "r": only receives
//       There's only one PSM because iOS refuses connections to any others that are published.
//     B1E70022 read: how many bytes the last channel to close had received, as UInt32 LE
func id(_ n: String) -> CBUUID { CBUUID(string: "B1E7\(n)-5A3F-4DF6-B802-3D3011084818") }

let sourceData = Data((0..<100_000).map { UInt8($0 % 251) })

/// One end of an L2CAP channel
final class Channel: NSObject, StreamDelegate {
    private let channel: CBL2CAPChannel
    private let input: InputStream
    private let output: OutputStream
    private var unsent = Data()
    private var mode: UInt8?
    private let onClose: (Channel, String) -> Void
    private(set) var received = 0
    private var isFinishing = false
    private var isClosed = false

    init(_ channel: CBL2CAPChannel, onClose: @escaping (Channel, String) -> Void) {
        self.channel = channel
        input = channel.inputStream
        output = channel.outputStream
        self.onClose = onClose
        super.init()
        for stream in [input, output] as [Stream] {
            stream.delegate = self
            stream.schedule(in: .main, forMode: .common)
            stream.open()
        }
    }

    private func close(_ reason: String) {
        guard !isClosed else { return }
        isClosed = true
        for stream in [input, output] as [Stream] {
            stream.delegate = nil
            stream.close()
            stream.remove(from: .main, forMode: .common)
        }
        onClose(self, "\(reason) after receiving \(received) bytes")
    }

    // Closing the stream would discard anything that iOS hasn't sent yet, and it doesn't say when
    // it has. The delay is long enough for tests that are slow to read.
    private func finish() {
        guard !isFinishing else { return }
        isFinishing = true
        DispatchQueue.main.asyncAfter(deadline: .now() + 4) { [weak self] in self?.close("finished") }
    }

    func stream(_ stream: Stream, handle event: Stream.Event) {
        switch event {
        case .hasBytesAvailable, .hasSpaceAvailable: pump()
        case .endEncountered: close("closed by peer")
        case .errorOccurred: close("failed (\(stream.streamError?.localizedDescription ?? "?"))")
        default: break
        }
    }

    // Nothing more is read until the last data has been echoed, so the peer has to wait.
    private func pump() {
        while !isClosed {
            while !unsent.isEmpty && output.hasSpaceAvailable {
                let n = unsent.withUnsafeBytes {
                    output.write($0.bindMemory(to: UInt8.self).baseAddress!, maxLength: $0.count)
                }
                guard n > 0 else { return }
                unsent = Data(unsent.dropFirst(n))
            }
            guard unsent.isEmpty else { return }
            if mode == UInt8(ascii: "s") { finish(); return }
            guard input.hasBytesAvailable else { return }
            var buffer = [UInt8](repeating: 0, count: 8192)
            let n = input.read(&buffer, maxLength: buffer.count)
            guard n > 0 else { return }
            received += n
            unsent = Data(buffer[..<n])
            if mode == nil {
                mode = unsent.first
                unsent = mode == UInt8(ascii: "s") ? sourceData : Data(unsent.dropFirst())
            }
            if mode == UInt8(ascii: "r") { unsent = Data() }
        }
    }
}

final class Peripheral: NSObject, ObservableObject, CBPeripheralManagerDelegate {
    @Published var status = "Starting"
    @Published var lines: [String] = []
    private var manager: CBPeripheralManager!
    private var echo = Data("initial".utf8)
    private var counters: [CBUUID: UInt32] = [:]
    private var subscribed: Set<CBUUID> = []
    private var pending: [CBMutableService] = []
    private var psm: CBL2CAPPSM = 0
    private var lastReceived = 0
    private var channels: Set<Channel> = []
    private var ticks = 0
    private var timer: Timer?

    private let heart = CBMutableCharacteristic(type: CBUUID(string: "2A37"), properties: .notify, value: nil, permissions: [])
    private let fast = CBMutableCharacteristic(type: id("0005"), properties: .notify, value: nil, permissions: [])
    private let slow = CBMutableCharacteristic(type: id("0006"), properties: .indicate, value: nil, permissions: [])

    override init() {
        super.init()
        manager = CBPeripheralManager(delegate: self, queue: .main)
    }

    func log(_ s: String) {
        print(s)
        lines.insert(s, at: 0)
        if lines.count > 200 { lines.removeLast() }
    }

    func peripheralManagerDidUpdateState(_ m: CBPeripheralManager) {
        log("state \(m.state.rawValue)")
        guard m.state == .poweredOn else {
            status = m.state == .unauthorized ? "Bluetooth permission denied" : "Bluetooth not ready (\(m.state.rawValue))"
            return
        }
        m.removeAllServices()
        m.publishL2CAPChannel(withEncryption: false)
    }

    func peripheralManager(_ m: CBPeripheralManager, didPublishL2CAPChannel psm: CBL2CAPPSM, error: Error?) {
        log("published L2CAP PSM \(psm) \(error.map { "ERROR \($0)" } ?? "ok")")
        if let error { status = "Failed: \(error.localizedDescription)"; return }
        self.psm = psm
        addServices()
    }

    func peripheralManager(_ m: CBPeripheralManager, didOpen channel: CBL2CAPChannel?, error: Error?) {
        guard let channel else { log("L2CAP open failed \(error.map { "\($0)" } ?? "")"); return }
        log("L2CAP opened")
        channels.insert(Channel(channel) { [weak self] channel, reason in
            self?.log("L2CAP \(reason)")
            self?.lastReceived = channel.received
            self?.channels.remove(channel)
        })
    }

    private func addServices() {
        let included = CBMutableService(type: id("0010"), primary: false)
        included.characteristics = [CBMutableCharacteristic(type: id("0011"), properties: .read, value: Data("included".utf8), permissions: .readable)]
        let hr = CBMutableService(type: CBUUID(string: "180D"), primary: true)
        hr.characteristics = [heart]
        let test = CBMutableService(type: id("0001"), primary: true)
        test.includedServices = [included]
        let rw = CBMutableCharacteristic(type: id("0003"), properties: [.read, .write], value: nil, permissions: [.readable, .writeable])
        rw.descriptors = [CBMutableDescriptor(type: CBUUID(string: CBUUIDCharacteristicUserDescriptionString), value: "Echo value")]
        test.characteristics = [
            CBMutableCharacteristic(type: id("0002"), properties: .read, value: nil, permissions: .readable),
            rw,
            CBMutableCharacteristic(type: id("0004"), properties: .writeWithoutResponse, value: nil, permissions: .writeable),
            fast, slow,
            CBMutableCharacteristic(type: id("0007"), properties: [.read, .write], value: nil, permissions: [.readable, .writeable]),
        ]
        let l2cap = CBMutableService(type: id("0020"), primary: true)
        l2cap.characteristics = ["0021", "0022"].map {
            CBMutableCharacteristic(type: id($0), properties: .read, value: nil, permissions: .readable)
        }
        pending = [included, hr, test, l2cap]
        addNext()
    }

    private func addNext() {
        guard !pending.isEmpty else {
            manager.startAdvertising([CBAdvertisementDataLocalNameKey: "BlueyTest",
                                      CBAdvertisementDataServiceUUIDsKey: [CBUUID(string: "180D")]])
            return
        }
        manager.add(pending.removeFirst())
    }

    func peripheralManager(_ m: CBPeripheralManager, didAdd s: CBService, error: Error?) {
        log("added \(s.uuid) \(error.map { "ERROR \($0)" } ?? "ok")")
        if let error { status = "Failed: \(error.localizedDescription)"; return }
        addNext()
    }

    func peripheralManagerDidStartAdvertising(_ m: CBPeripheralManager, error: Error?) {
        status = error.map { "Failed: \($0.localizedDescription)" } ?? "Advertising as BlueyTest"
        log(status)
        timer?.invalidate()
        timer = Timer.scheduledTimer(withTimeInterval: 0.2, repeats: true) { [weak self] _ in self?.tick() }
    }

    private func tick() {
        ticks += 1
        send(fast)
        if ticks % 5 == 0 {
            send(slow)
            if subscribed.contains(heart.uuid) {
                _ = manager.updateValue(Data([0, UInt8(60 + (ticks / 5) % 40)]), for: heart, onSubscribedCentrals: nil)
            }
        }
    }

    private func send(_ c: CBMutableCharacteristic) {
        guard subscribed.contains(c.uuid) else { return }
        let n = counters[c.uuid, default: 0]
        // The counter only advances if the value was queued, so a gap seen by the central is a real loss.
        if manager.updateValue(withUnsafeBytes(of: n.littleEndian) { Data($0) }, for: c, onSubscribedCentrals: nil) {
            counters[c.uuid] = n + 1
        }
    }

    func peripheralManager(_ m: CBPeripheralManager, central: CBCentral, didSubscribeTo c: CBCharacteristic) {
        log("subscribe \(c.uuid)")
        counters[c.uuid] = 0
        subscribed.insert(c.uuid)
    }

    func peripheralManager(_ m: CBPeripheralManager, central: CBCentral, didUnsubscribeFrom c: CBCharacteristic) {
        log("unsubscribe \(c.uuid)")
        subscribed.remove(c.uuid)
    }

    func peripheralManager(_ m: CBPeripheralManager, didReceiveRead r: CBATTRequest) {
        log("read \(r.characteristic.uuid) offset \(r.offset)")
        let value: Data
        switch r.characteristic.uuid {
        case id("0002"): value = Data("bluey-read".utf8)
        case id("0003"): value = echo
        case id("0021"): value = withUnsafeBytes(of: psm.littleEndian) { Data($0) }
        case id("0022"): value = withUnsafeBytes(of: UInt32(lastReceived).littleEndian) { Data($0) }
        default: m.respond(to: r, withResult: .readNotPermitted); return
        }
        guard r.offset <= value.count else { m.respond(to: r, withResult: .invalidOffset); return }
        r.value = value.subdata(in: r.offset..<value.count)
        m.respond(to: r, withResult: .success)
    }

    func peripheralManager(_ m: CBPeripheralManager, didReceiveWrite rs: [CBATTRequest]) {
        guard let first = rs.first else { return }
        var next = Data()
        for r in rs.sorted(by: { $0.offset < $1.offset }) {
            log("write \(r.characteristic.uuid) offset \(r.offset) \(r.value?.count ?? 0) bytes")
            guard [id("0003"), id("0004")].contains(r.characteristic.uuid) else {
                m.respond(to: first, withResult: .writeNotPermitted); return
            }
            guard r.offset == next.count else { m.respond(to: first, withResult: .invalidOffset); return }
            next.append(r.value ?? Data())
        }
        echo = next
        m.respond(to: first, withResult: .success)
    }
}

@main
struct BlueyPeripheralApp: App {
    @StateObject private var p = Peripheral()
    var body: some Scene {
        WindowGroup {
            VStack(alignment: .leading, spacing: 12) {
                Text(p.status).font(.title)
                Text("Keep this app open while testing.").foregroundColor(.secondary)
                List(Array(p.lines.enumerated()), id: \.offset) { Text($0.element).font(.system(.body, design: .monospaced)) }
            }
            .padding()
            .onAppear { UIApplication.shared.isIdleTimerDisabled = true }
        }
    }
}
