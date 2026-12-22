// A simulated Web Bluetooth peripheral with the same services as
// ios-test-peripheral. It follows Chrome's behaviour, including its errors.
(() => {
  const DELAY = 5;
  const testUuid = (n) => `b1e7${n.toString(16).padStart(4, "0")}-5a3f-4df6-b802-3d3011084818`;
  const shortUuid = (n) => `0000${n.toString(16).padStart(4, "0")}-0000-1000-8000-00805f9b34fb`;
  const error = (name, message) => new DOMException(message, name);
  const wait = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
  const bytes = (text) => new TextEncoder().encode(text);
  // Offset within a larger buffer, which is allowed and easy to get wrong
  const view = (data) => {
    const buffer = new Uint8Array(data.length + 8).fill(0xee);
    buffer.set(data, 4);
    return new DataView(buffer.buffer, 4, data.length);
  };

  class Server {
    connected = false;
    #aborts = new Set();
    #attempts = new Set();
    constructor(device) {
      this.device = device;
    }

    // Runs an operation that fails if the connection is lost
    async operation(busy, run) {
      if (!this.connected) throw error("NetworkError", "GATT Server is disconnected. Cannot perform GATT operations. (Re)connect first with `device.gatt.connect`.");
      if (busy?.active) throw error("NetworkError", "GATT operation already in progress.");
      if (busy) busy.active = true;
      let abort;
      const aborted = new Promise((_, reject) => {
        abort = () => reject(error("NetworkError", "GATT Server is disconnected. Cannot perform GATT operations. (Re)connect first with `device.gatt.connect`."));
      });
      this.#aborts.add(abort);
      try {
        return await Promise.race([wait(DELAY).then(run), aborted]);
      } finally {
        this.#aborts.delete(abort);
        if (busy) busy.active = false;
      }
    }

    async connect() {
      if (this.#attempts.size) throw error("NetworkError", "Connection Error: Connection attempt failed.");
      let abort;
      const aborted = new Promise((_, reject) => {
        abort = () => reject(error("AbortError", "Connection attempt was aborted."));
      });
      this.#attempts.add(abort);
      try {
        await Promise.race([wait(30), aborted]);
      } finally {
        this.#attempts.delete(abort);
      }
      if (!this.connected) {
        this.connected = true;
        this.services = this.device.createServices();
        const { disconnectAfter } = window.fakeBluetooth;
        if (disconnectAfter) setTimeout(() => this.lost(), disconnectAfter);
      }
      return this;
    }

    lost() {
      if (!this.connected) return;
      this.connected = false;
      for (const abort of this.#aborts) abort();
      for (const service of this.services) {
        for (const c of service.characteristics) c.stop();
      }
      this.device.dispatchEvent(new Event("gattserverdisconnected"));
    }

    disconnect() {
      for (const abort of this.#attempts) abort();
      this.lost();
    }

    getPrimaryServices(uuid) {
      return this.operation(null, () => {
        const found = this.services.filter(
          (s) => this.device.allowed.has(s.uuid) && (!uuid || s.uuid === uuid),
        );
        if (!found.length) throw error("NotFoundError", "No Services found in device.");
        return found;
      });
    }
  }

  class Service {
    isPrimary = true;
    constructor(device, uuid, characteristics) {
      this.device = device;
      this.uuid = uuid;
      this.characteristics = characteristics;
      for (const c of characteristics) c.service = this;
    }
    getCharacteristics() {
      return this.device.gatt.operation(null, () => {
        if (!this.characteristics.length) throw error("NotFoundError", "No Characteristics found in service.");
        return this.characteristics;
      });
    }
  }

  class Characteristic extends EventTarget {
    value = null;
    busy = { active: false };
    #timer = null;
    constructor(uuid, properties, { read, write, interval, descriptors = {} } = {}) {
      super();
      this.uuid = uuid;
      this.properties = Object.fromEntries(
        ["broadcast", "read", "writeWithoutResponse", "write", "notify", "indicate",
          "authenticatedSignedWrites", "reliableWrite", "writableAuxiliaries",
        ].map((p) => [p, properties.includes(p)]),
      );
      this.read = read;
      this.write = write;
      this.interval = interval;
      if (interval) {
        const bit = properties.includes("notify") ? 1 : 2;
        descriptors[0x2902] = () => new Uint8Array([this.#timer ? bit : 0, 0]);
      }
      this.descriptors = Object.entries(descriptors).map(([n, read]) => ({
        characteristic: this,
        uuid: shortUuid(Number(n)),
        value: null,
        readValue() {
          return this.characteristic.operation(() => (this.value = view(read())));
        },
      }));
    }
    operation(run) {
      return this.service.device.gatt.operation(this.busy, run);
    }
    update(data) {
      this.value = view(data);
      this.dispatchEvent(new Event("characteristicvaluechanged"));
      return this.value;
    }
    readValue() {
      return this.operation(() => {
        // This is all that Chrome says on macOS
        if (!this.read) throw error("NotSupportedError", "GATT operation failed for unknown reason.");
        return this.update(this.read());
      });
    }
    writeValueWithResponse(data) {
      const copy = new Uint8Array(data);
      return this.operation(() => {
        if (!this.write) throw error("NotSupportedError", "GATT operation not permitted.");
        this.write(copy);
      });
    }
    writeValueWithoutResponse(data) {
      return this.writeValueWithResponse(data);
    }
    startNotifications() {
      return this.operation(() => {
        if (!this.interval) throw error("NotSupportedError", "GATT Error: Not supported.");
        if (this.#timer) return this;
        let count = 0;
        this.#timer = setInterval(() => {
          const data = new Uint8Array(4);
          new DataView(data.buffer).setUint32(0, count++, true);
          this.update(data);
        }, this.interval);
        return this;
      });
    }
    stopNotifications() {
      return this.operation(() => {
        this.stop();
        return this;
      });
    }
    stop() {
      clearInterval(this.#timer);
      this.#timer = null;
    }
    getDescriptors() {
      return this.operation(() => {
        if (!this.descriptors.length) throw error("NotFoundError", "No Descriptors found in Characteristic.");
        return this.descriptors;
      });
    }
  }

  class Device extends EventTarget {
    id = "fake-device";
    name = "BlueyTest";
    allowed = new Set();
    echo = bytes("initial");
    gatt = new Server(this);
    createServices() {
      const setEcho = (data) => (this.echo = data);
      return [
        new Service(this, shortUuid(0x180d), []),
        new Service(this, testUuid(1), [
          new Characteristic(testUuid(2), ["read"], { read: () => bytes("bluey-read") }),
          new Characteristic(testUuid(3), ["read", "write"], {
            read: () => this.echo,
            write: setEcho,
            descriptors: {
              0x2900: () => new Uint8Array([1, 0]),
              0x2901: () => bytes("Echo value"),
            },
          }),
          new Characteristic(testUuid(4), ["writeWithoutResponse"], { write: setEcho }),
          new Characteristic(testUuid(5), ["notify"], { interval: 200 }),
          new Characteristic(testUuid(6), ["indicate"], { interval: 1000 }),
          new Characteristic(testUuid(7), ["read", "write"]),
        ]),
      ];
    }
  }

  const device = new Device();
  window.fakeBluetooth = { device, disconnectAfter: 0 };
  Object.defineProperty(navigator, "bluetooth", {
    value: {
      async requestDevice({ filters = [], optionalServices = [] } = {}) {
        if (window.fakeBluetooth.dismissChooser) throw error("NotFoundError", "User cancelled the requestDevice() chooser.");
        for (const filter of filters) for (const uuid of filter.services ?? []) device.allowed.add(uuid);
        for (const uuid of optionalServices) device.allowed.add(uuid);
        return device;
      },
    },
  });
})();
