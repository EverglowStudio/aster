import Foundation

func makeUUIDv7() -> UUID {
    let milliseconds = UInt64(Date().timeIntervalSince1970 * 1_000)
    var random = SystemRandomNumberGenerator()
    var bytes = [UInt8](repeating: 0, count: 16)
    for index in 0..<6 {
        bytes[index] = UInt8(truncatingIfNeeded: milliseconds >> ((5 - index) * 8))
    }
    for index in 6..<16 {
        bytes[index] = UInt8.random(in: .min ... .max, using: &random)
    }
    bytes[6] = (bytes[6] & 0x0f) | 0x70
    bytes[8] = (bytes[8] & 0x3f) | 0x80
    return UUID(uuid: (bytes[0], bytes[1], bytes[2], bytes[3],
                       bytes[4], bytes[5], bytes[6], bytes[7],
                       bytes[8], bytes[9], bytes[10], bytes[11],
                       bytes[12], bytes[13], bytes[14], bytes[15]))
}
