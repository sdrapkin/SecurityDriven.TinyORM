using System;
#if NETCOREAPP3_0_OR_GREATER
using System.Buffers.Binary;
using System.Numerics;
#endif
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Threading;

namespace SecurityDriven.TinyORM.Helpers
{
	public static class SequentialGuid
	{
		// https://tools.ietf.org/html/rfc4122 UUID zero-tick starts on 1582-October-15 00:00:00.000 UTC
		static readonly long UuidStartTicks = new DateTime(1582, 10, 15, 0, 0, 0, DateTimeKind.Utc).Ticks;

		const ulong TIMESTAMP_MASK = 0x0FFF_FFFF_FFFF_FFFFUL;
		const ulong VERSION_1_BITS = 0x1000_0000_0000_0000UL;
		const int RANDOM_BUFFER_BYTES = 1024; // 128 GUIDs per CSPRNG refill

		static long s_lastTimestamp;

#if !(NETSTANDARD2_1_OR_GREATER || NETCOREAPP2_1_OR_GREATER)
		static readonly RandomNumberGenerator s_rng = RandomNumberGenerator.Create();
#endif

		[ThreadStatic]
		static RandomBuffer t_randomBuffer;

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static Guid NewSequentialGuid()
		{
			var guidStruct = default(GuidStruct);
			guidStruct.Low64 = NextRandomInt64();
			WriteTimestamp(ref guidStruct, NextMonotonicTimestamp());
			return guidStruct.Value;
		}// NewSequentialGuid()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static DateTime ExtractDateTimeUtc(this Guid g)
		{
			var guidStruct = new GuidStruct { Value = g };
			long timestamp = ReadTimestamp(in guidStruct);
			return new DateTime(timestamp + UuidStartTicks, DateTimeKind.Utc);
		}// ExtractDateTimeUtc()

#if Experimental
		/// <summary>
		/// Returns SMALLEST guid with the given utc timestamp. Useful for time-based database range searches.
		/// </summary>
		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static Guid LowerGuidForDateTimeUtc(DateTime utc)
		{
			long timestamp = utc.Ticks - UuidStartTicks;
			if (timestamp < 0) ThrowTimestampOutOfRangeException(nameof(utc));

			var guidStruct = default(GuidStruct);
			WriteTimestamp(ref guidStruct, timestamp);
			return guidStruct.Value;
		}// LowerGuidForDateTimeUtc()

		/// <summary>
		/// Returns LARGEST guid with the given utc timestamp. Useful for time-based database range searches.
		/// </summary>
		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static Guid UpperGuidForDateTimeUtc(DateTime utc)
		{
			long timestamp = utc.Ticks - UuidStartTicks;
			if (timestamp < 0) ThrowTimestampOutOfRangeException(nameof(utc));

			var guidStruct = new GuidStruct { Low64 = -1L };
			WriteTimestamp(ref guidStruct, timestamp);
			return guidStruct.Value;
		}// UpperGuidForDateTimeUtc()

		[MethodImpl(MethodImplOptions.NoInlining)]
		static void ThrowTimestampOutOfRangeException(string paramName) =>
			throw new ArgumentOutOfRangeException(paramName, "Timestamp must be on or after 1582-10-15 00:00:00 UTC.");
#endif

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static long NextMonotonicTimestamp()
		{
			long now = DateTime.UtcNow.Ticks - UuidStartTicks;
			long last = Volatile.Read(ref s_lastTimestamp);
			while (true)
			{
				long next = now > last ? now : last + 1;
				long original = Interlocked.CompareExchange(ref s_lastTimestamp, next, last);
				if (original == last) return next;
				last = original;
			}//while
		}// NextMonotonicTimestamp()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static long NextRandomInt64()
		{
			var rb = t_randomBuffer;
			if (rb != null)
			{
				int offset = rb.Offset;
				if ((uint)offset <= (uint)(RANDOM_BUFFER_BYTES - sizeof(long)))
				{
					rb.Offset = offset + sizeof(long);
					return BitConverter.ToInt64(rb.Bytes, offset);
				}
			}

			return NextRandomInt64Slow(rb);
		}// NextRandomInt64()

		[MethodImpl(MethodImplOptions.NoInlining)]
		static long NextRandomInt64Slow(RandomBuffer rb)
		{
			if (rb == null)
			{
				rb = new RandomBuffer();
				t_randomBuffer = rb;
			}

#if NETSTANDARD2_1_OR_GREATER || NETCOREAPP2_1_OR_GREATER
			RandomNumberGenerator.Fill(rb.Bytes);
#else
			s_rng.GetBytes(rb.Bytes);
#endif
			rb.Offset = sizeof(long);
			return BitConverter.ToInt64(rb.Bytes, 0);
		}// NextRandomInt64Slow()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static void WriteTimestamp(ref GuidStruct guidStruct, long timestamp)
		{
#if NETCOREAPP3_0_OR_GREATER
			if (BitConverter.IsLittleEndian)
			{
				ulong tagged = ((ulong)timestamp & TIMESTAMP_MASK) | VERSION_1_BITS;
				guidStruct.High64 = BitOperations.RotateLeft(BinaryPrimitives.ReverseEndianness(tagged), 16);
				return;
			}
#endif
			guidStruct.B8 = (byte)(timestamp >> 8);
			guidStruct.B9 = (byte)timestamp;
			guidStruct.BA = (byte)(((timestamp >> 56) & 0x0F) | 0x10);
			guidStruct.BB = (byte)(timestamp >> 48);
			guidStruct.BC = (byte)(timestamp >> 40);
			guidStruct.BD = (byte)(timestamp >> 32);
			guidStruct.BE = (byte)(timestamp >> 24);
			guidStruct.BF = (byte)(timestamp >> 16);
		}// WriteTimestamp()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static long ReadTimestamp(in GuidStruct guidStruct)
		{
#if NETCOREAPP3_0_OR_GREATER
			if (BitConverter.IsLittleEndian)
			{
				ulong reversed = BitOperations.RotateRight(guidStruct.High64, 16);
				return (long)(BinaryPrimitives.ReverseEndianness(reversed) & TIMESTAMP_MASK);
			}
#endif
			return ((long)(guidStruct.BA & 0x0F) << 56)
				| ((long)guidStruct.BB << 48)
				| ((long)guidStruct.BC << 40)
				| ((long)guidStruct.BD << 32)
				| ((long)guidStruct.BE << 24)
				| ((long)guidStruct.BF << 16)
				| ((long)guidStruct.B8 << 8)
				| guidStruct.B9;
		}// ReadTimestamp()

		sealed class RandomBuffer
		{
			public readonly byte[] Bytes = new byte[RANDOM_BUFFER_BYTES];
			public int Offset = RANDOM_BUFFER_BYTES;
		}// class RandomBuffer

		#region GuidStruct
		[StructLayout(LayoutKind.Explicit, Pack = 1)]
		struct GuidStruct
		{
			[FieldOffset(0)]
			public Guid Value;

			[FieldOffset(0)]
			public long Low64;

			[FieldOffset(8)]
			public ulong High64;

			[FieldOffset(8)]
			public byte B8;
			[FieldOffset(9)]
			public byte B9;
			[FieldOffset(10)]
			public byte BA;
			[FieldOffset(11)]
			public byte BB;
			[FieldOffset(12)]
			public byte BC;
			[FieldOffset(13)]
			public byte BD;
			[FieldOffset(14)]
			public byte BE;
			[FieldOffset(15)]
			public byte BF;
		}// struct GuidStruct
		#endregion
	}//class SequentialGuid
}//ns