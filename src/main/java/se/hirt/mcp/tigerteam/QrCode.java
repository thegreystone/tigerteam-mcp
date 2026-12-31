/*
 * Copyright (C) 2026 Marcus Hirt
 *
 * This software is free:
 *
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that the following conditions
 * are met:
 *
 * 1. Redistributions of source code must retain the above copyright
 *    notice, this list of conditions and the following disclaimer.
 * 2. Redistributions in binary form must reproduce the above copyright
 *    notice, this list of conditions and the following disclaimer in the
 *    documentation and/or other materials provided with the distribution.
 * 3. The name of the author may not be used to endorse or promote products
 *    derived from this software without specific prior written permission.
 *
 * THIS SOFTWARE IS PROVIDED BY THE AUTHOR ``AS IS'' AND ANY EXPRESSED OR
 * IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED WARRANTIES
 * OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE DISCLAIMED.
 * IN NO EVENT SHALL THE AUTHOR BE LIABLE FOR ANY DIRECT, INDIRECT,
 * INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING, BUT
 * NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE,
 * DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY
 * THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT
 * (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE OF
 * THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
 */
package se.hirt.mcp.tigerteam;

import java.nio.charset.StandardCharsets;

/**
 * TT-12e: a QR code (ISO/IEC 18004) in byte mode with error correction level M. Versions 1 to 20
 * are enough for every pairing code.
 */
final class QrCode {
	/** The white margin that a scanner needs, in modules. */
	static final int QUIET_ZONE = 4;
	/** For versions 1 to 20 with level M: bytes without error correction, and number of blocks. */
	private static final int[] DATA_BYTES = {16, 28, 44, 64, 86, 108, 124, 154, 182, 216, 254, 290, 334, 365, 415, 453,
			507, 563, 627, 669};
	private static final int[] BLOCKS = {1, 1, 1, 2, 2, 4, 4, 4, 5, 5, 5, 8, 9, 9, 10, 10, 11, 13, 14, 16};

	private final int version;
	private final int size;
	/** Row first. */
	private final boolean[][] dark;
	/** Patterns that every code has at the same place. The mask does not change them. */
	private final boolean[][] fixed;

	private QrCode(int version) {
		this.version = version;
		size = 4 * version + 17;
		dark = new boolean[size][size];
		fixed = new boolean[size][size];
		for (int i = 0; i < size; i++) {
			set(6, i, i % 2 == 0);
			set(i, 6, i % 2 == 0);
		}
		square(3, 3, 4);
		square(size - 4, 3, 4);
		square(3, size - 4, 4);
		drawAlignment();
		drawFormat(0);
		if (version >= 7)
			drawVersion();
	}

	/** The smallest code for this text. */
	static QrCode encode(String text) {
		QrCode best = null;
		int bestPenalty = Integer.MAX_VALUE;
		for (int mask = 0; mask < 8; mask++) {
			QrCode code = encode(text, mask);
			int penalty = code.penalty();
			if (penalty < bestPenalty) {
				best = code;
				bestPenalty = penalty;
			}
		}
		return best;
	}

	/** Each of the masks 0 to 7 gives a valid code. Some are easier to scan than others. */
	static QrCode encode(String text, int mask) {
		byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
		int version = 1;
		while (version <= DATA_BYTES.length && bytes.length > capacity(version))
			version++;
		if (version > DATA_BYTES.length)
			throw new IllegalArgumentException("The text has " + bytes.length + " bytes. The QR code can have "
					+ capacity(DATA_BYTES.length) + ".");
		QrCode code = new QrCode(version);
		code.drawData(code.withErrorCorrection(data(bytes, version)), mask);
		code.drawFormat(mask);
		return code;
	}

	/** In bytes. Mode, length and end need the rest. */
	static int capacity(int version) {
		return DATA_BYTES[version - 1] - 1 - lengthBytes(version);
	}

	private static int lengthBytes(int version) {
		return version < 10 ? 1 : 2;
	}

	int version() {
		return version;
	}

	int size() {
		return size;
	}

	boolean dark(int x, int y) {
		return dark[y][x];
	}

	/** One path on a white square that includes the margin, so it also works on a dark page. */
	String svg() {
		int width = size + 2 * QUIET_ZONE;
		var svg = new StringBuilder("<svg xmlns=\"http://www.w3.org/2000/svg\" viewBox=\"0 0 ").append(width)
				.append(' ').append(width).append("\" shape-rendering=\"crispEdges\"><rect width=\"").append(width)
				.append("\" height=\"").append(width).append("\" fill=\"#fff\"/><path fill=\"#000\" d=\"");
		for (int y = 0; y < size; y++) {
			for (int x = 0; x < size; x++) {
				int start = x;
				while (x < size && dark[y][x])
					x++;
				if (x > start)
					svg.append('M').append(start + QUIET_ZONE).append(' ').append(y + QUIET_ZONE).append('h')
							.append(x - start).append("v1h-").append(x - start).append('z');
			}
		}
		return svg.append("\"/></svg>").toString();
	}

	// ── Bytes ──

	/**
	 * 4 bits for byte mode, the length, the text, 4 zero bits as the end, and then two filling
	 * bytes in turn.
	 */
	private static byte[] data(byte[] text, int version) {
		int lengthBytes = lengthBytes(version);
		var content = new byte[lengthBytes + text.length];
		content[0] = (byte) (text.length >> 8);
		content[lengthBytes - 1] = (byte) text.length;
		System.arraycopy(text, 0, content, lengthBytes, text.length);
		var data = new byte[DATA_BYTES[version - 1]];
		data[0] = 0x40;
		// The mode has only 4 bits, so each byte is split.
		for (int i = 0; i < content.length; i++) {
			data[i] |= (byte) ((content[i] & 0xff) >> 4);
			data[i + 1] = (byte) (content[i] << 4);
		}
		for (int i = content.length + 1; i < data.length; i++)
			data[i] = (byte) ((i - content.length) % 2 == 1 ? 0xec : 0x11);
		return data;
	}

	/** Splits the data into blocks, and takes one byte of each block in turn. */
	private byte[] withErrorCorrection(byte[] data) {
		int free = 0;
		for (boolean[] row : fixed) {
			for (boolean f : row)
				free += f ? 0 : 1;
		}
		int blocks = BLOCKS[version - 1], shortLength = data.length / blocks;
		int shortBlocks = blocks - data.length % blocks;
		var all = new byte[free / 8];
		int[] divisor = divisor((all.length - data.length) / blocks);
		for (int block = 0, start = 0; block < blocks; block++) {
			int length = block < shortBlocks ? shortLength : shortLength + 1;
			for (int i = 0; i < length; i++)
				all[i * blocks + block - (i < shortLength ? 0 : shortBlocks)] = data[start + i];
			int[] correction = remainder(data, start, length, divisor);
			for (int i = 0; i < correction.length; i++)
				all[data.length + i * blocks + block] = (byte) correction[i];
			start += length;
		}
		return all;
	}

	/** Reed-Solomon: the product of (x - 2^i), without the first coefficient, which is always 1. */
	private static int[] divisor(int degree) {
		var divisor = new int[degree];
		divisor[degree - 1] = 1;
		for (int i = 0, root = 1; i < degree; i++, root = multiply(root, 2)) {
			for (int j = 0; j < degree; j++)
				divisor[j] = multiply(divisor[j], root) ^ (j + 1 < degree ? divisor[j + 1] : 0);
		}
		return divisor;
	}

	private static int[] remainder(byte[] data, int start, int length, int[] divisor) {
		var rest = new int[divisor.length];
		for (int i = start; i < start + length; i++) {
			int factor = (data[i] & 0xff) ^ rest[0];
			System.arraycopy(rest, 1, rest, 0, rest.length - 1);
			rest[rest.length - 1] = 0;
			for (int j = 0; j < rest.length; j++)
				rest[j] ^= multiply(divisor[j], factor);
		}
		return rest;
	}

	/** In the field GF(256) of QR codes. */
	private static int multiply(int a, int b) {
		int product = 0;
		for (; b != 0; b >>= 1) {
			if ((b & 1) != 0)
				product ^= a;
			a = a << 1 ^ (a >> 7) * 0x11d;
		}
		return product;
	}

	// ── Drawing ──

	private void set(int x, int y, boolean value) {
		dark[y][x] = value;
		fixed[y][x] = true;
	}

	/** A dark center, a light ring and a dark ring. With radius 4 the outer light ring too. */
	private void square(int centerX, int centerY, int radius) {
		for (int y = Math.max(0, centerY - radius); y <= Math.min(size - 1, centerY + radius); y++) {
			for (int x = Math.max(0, centerX - radius); x <= Math.min(size - 1, centerX + radius); x++) {
				int distance = Math.max(Math.abs(x - centerX), Math.abs(y - centerY));
				set(x, y, radius == 2 ? distance != 1 : distance != 2 && distance != 4);
			}
		}
	}

	private void drawAlignment() {
		if (version == 1)
			return;
		int count = version / 7 + 2, last = size - 7;
		// The distance is even and the same everywhere, only the first one can be shorter.
		int distance = Math.ceilDiv(last - 6, 2 * (count - 1)) * 2;
		for (int row = 0; row < count; row++) {
			for (int column = 0; column < count; column++) {
				boolean first = row == 0 || column == 0;
				if (first && (row + column == 0 || row + column == count - 1))
					continue; // A large square is there.
				square(column == 0 ? 6 : last - (count - 1 - column) * distance,
						row == 0 ? 6 : last - (count - 1 - row) * distance, 2);
			}
		}
	}

	/** Level M and the mask, twice. */
	private void drawFormat(int mask) {
		int bits = withCheckBits(mask, 10, 0x537) ^ 0x5412;
		for (int i = 0; i < 15; i++) {
			boolean bit = (bits >> i & 1) != 0;
			// Around the square at the top left, without the dotted lines.
			if (i < 8)
				set(8, i < 6 ? i : i + 1, bit);
			else
				set(i == 8 ? 7 : 14 - i, 8, bit);
			// The other half of the copies is at the two other squares.
			if (i < 8)
				set(size - 1 - i, 8, bit);
			else
				set(8, size - 15 + i, bit);
		}
		set(8, size - 8, true);
	}

	private void drawVersion() {
		int bits = withCheckBits(version, 12, 0x1f25);
		for (int i = 0; i < 18; i++) {
			boolean bit = (bits >> i & 1) != 0;
			set(size - 11 + i % 3, i / 3, bit);
			set(i / 3, size - 11 + i % 3, bit);
		}
	}

	private static int withCheckBits(int value, int count, int divisor) {
		int rest = value;
		for (int i = 0; i < count; i++)
			rest = rest << 1 ^ (rest >> count - 1) * divisor;
		return value << count | rest;
	}

	/** In pairs of columns from the right, going up and down in turn. */
	private void drawData(byte[] bytes, int mask) {
		int next = 0;
		boolean up = true;
		for (int right = size - 1; right > 0; right -= 2, up = !up) {
			if (right == 6)
				right--; // The dotted line.
			for (int i = 0; i < size; i++) {
				int y = up ? size - 1 - i : i;
				for (int x = right; x >= right - 1; x--) {
					if (fixed[y][x])
						continue;
					// A few modules can be left at the end.
					boolean bit = next < bytes.length * 8 && (bytes[next / 8] >> 7 - next % 8 & 1) != 0;
					dark[y][x] = bit ^ masked(mask, x, y);
					next++;
				}
			}
		}
	}

	private static boolean masked(int mask, int x, int y) {
		return switch (mask) {
		case 0 -> (x + y) % 2 == 0;
		case 1 -> y % 2 == 0;
		case 2 -> x % 3 == 0;
		case 3 -> (x + y) % 3 == 0;
		case 4 -> (x / 3 + y / 2) % 2 == 0;
		case 5 -> x * y % 2 + x * y % 3 == 0;
		case 6 -> (x * y % 2 + x * y % 3) % 2 == 0;
		case 7 -> ((x + y) % 2 + x * y % 3) % 2 == 0;
		default -> throw new IllegalArgumentException("There are only the masks 0 to 7.");
		};
	}

	// ── Choosing the mask ──

	/**
	 * High if there are large areas of one color, or parts that look like one of the three large
	 * squares.
	 */
	private int penalty() {
		int penalty = 0, darkCount = 0;
		for (int i = 0; i < size; i++) {
			penalty += linePenalty(i, true) + linePenalty(i, false);
			for (int j = 0; j < size; j++) {
				darkCount += dark[i][j] ? 1 : 0;
				if (i > 0 && j > 0 && dark[i][j] == dark[i - 1][j] && dark[i][j] == dark[i][j - 1]
						&& dark[i][j] == dark[i - 1][j - 1])
					penalty += 3;
			}
		}
		int modules = size * size;
		return penalty + Math.abs(20 * darkCount - 10 * modules) / modules * 10;
	}

	private int linePenalty(int line, boolean row) {
		int penalty = 0, run = 0, last11 = 0;
		boolean previous = false;
		for (int i = 0; i < size; i++) {
			boolean current = row ? dark[line][i] : dark[i][line];
			run = i > 0 && current == previous ? run + 1 : 1;
			if (run >= 5)
				penalty += run == 5 ? 3 : 1;
			last11 = (last11 << 1 | (current ? 1 : 0)) & 0x7ff;
			if (i >= 10 && (last11 == 0b10111010000 || last11 == 0b00001011101))
				penalty += 40;
			previous = current;
		}
		return penalty;
	}
}
