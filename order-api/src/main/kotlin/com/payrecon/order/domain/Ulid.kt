package com.payrecon.order.domain

import java.security.SecureRandom

/**
 * ULID 생성기. 48비트 타임스탬프(ms) + 80비트 난수를 Crockford Base32 26자로 적는다.
 *
 * 주문번호 접미사로 쓰는 이유: 32비트(8자리 hex)는 7만 건대에서 생일 역설로 충돌이 실제로 났고(D1),
 * 80비트 난수는 같은 밀리초에 수만 건을 만들어도 충돌 확률이 사실상 0이다.
 * 같은 밀리초 안에서의 단조 증가는 보장하지 않는다. 주문번호는 정렬 키가 아니라 식별자다.
 */
object Ulid {
    /** Crockford Base32. 혼동하기 쉬운 I, L, O, U를 쓰지 않는다. */
    private const val ALPHABET = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"
    private const val TIME_CHARS = 10
    private const val RANDOM_BYTES = 10
    private const val BITS_PER_CHAR = 5
    private const val BYTE_MASK = 0xFFL
    private const val CHAR_MASK = 0x1FL
    const val LENGTH = 26
    const val MAX_TIME_MILLIS = (1L shl 48) - 1

    private val secureRandom = SecureRandom()

    /** 80비트 난수. 테스트에서 결정적으로 바꿔 끼울 수 있게 따로 둔다. */
    fun randomBytes(): ByteArray = ByteArray(RANDOM_BYTES).also(secureRandom::nextBytes)

    fun generate(epochMillis: Long, random: ByteArray = randomBytes()): String {
        require(epochMillis in 0..MAX_TIME_MILLIS) { "ULID 타임스탬프 범위를 벗어났다. 입력값: $epochMillis" }
        require(random.size == RANDOM_BYTES) { "ULID 난수는 ${RANDOM_BYTES}바이트여야 한다. 입력값: ${random.size}" }

        val chars = CharArray(LENGTH)
        var time = epochMillis
        for (index in TIME_CHARS - 1 downTo 0) {
            chars[index] = ALPHABET[(time and CHAR_MASK).toInt()]
            time = time ushr BITS_PER_CHAR
        }

        var buffer = 0L
        var bitsInBuffer = 0
        var charIndex = TIME_CHARS
        for (byte in random) {
            buffer = (buffer shl Byte.SIZE_BITS) or (byte.toLong() and BYTE_MASK)
            bitsInBuffer += Byte.SIZE_BITS
            while (bitsInBuffer >= BITS_PER_CHAR) {
                bitsInBuffer -= BITS_PER_CHAR
                chars[charIndex] = ALPHABET[((buffer ushr bitsInBuffer) and CHAR_MASK).toInt()]
                charIndex += 1
            }
        }
        return String(chars)
    }
}
