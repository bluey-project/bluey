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
func id(_ n: String) -> CBUUID { CBUUID(string: "B1E7\(n)-5A3F-4DF6-B802-3D3011084818") }

final class Peripheral: NSObject, ObservableObject, CBPeripheralManagerDelegate {
    @Published var status = "Starting"
    @Published var lines: [String] = []
    private var manager: CBPeripheralManager!
    private var echo = Data("initial".utf8)
    private var counters: [CBUUID: UInt32] = [:]
    private var subscribed: Set<CBUUID> = []
    private var pending: [CBMutableService] = []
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
        pending = [included, hr, test]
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
