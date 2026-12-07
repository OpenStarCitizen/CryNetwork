#include "StdAfx.h"
#include "Packet.h"
#include <cstring>

static_assert(sizeof(CPacket) == 1464, "CPacket size mismatch");
static_assert(sizeof(CPacket::UFooter) == 24, "CPacket::UFooter size mismatch");

uint64_t AdmissionAddrXor(const CNetAddress& address)
{
	if (address.m_which[0] != 2)
	{
		return 0;
	}

	CNetAddress::SSocketAddress socketAddress = address.GetSocketAddress();
	if (socketAddress.m_pAddress == nullptr)
	{
		return 0;
	}

	if (socketAddress.m_pAddress->sa_family == AF_INET)
	{
		uint32_t ipv4 = 0;
		std::memcpy(&ipv4, &socketAddress.m_pAddress->sa_data[2], sizeof(ipv4));
		return ipv4;
	}
	else if (socketAddress.m_pAddress->sa_family == AF_INET6)
	{
		uint64_t low = 0;
		uint64_t high = 0;
		std::memcpy(&low, &socketAddress.m_pAddress->sa_data[6], sizeof(low));
		std::memcpy(&high, &socketAddress.m_pAddress->sa_data[14], sizeof(high));
		return low ^ high;
	}

	return 0;
}

static CIGThreadSafeBlockPool g_packetPool(0x5B8, 0x154DD333000ULL, "Network Packet Pool");

void* CPacket::operator new(size_t size)
{
	CRY_ASSERT(size == sizeof(CPacket));
	return g_packetPool.Allocate();
}

void CPacket::operator delete(void* ptr)
{
	g_packetPool.Deallocate(ptr);
}

CPacket::CPacket(const CPacket& other)
	: m_stream()
	, m_receivedBytes(other.m_receivedBytes)
	, m_header(other.m_header)
{
	std::memcpy(&m_payload, &other.m_payload, sizeof(m_payload));
	const CBitStream& otherStream = other.m_stream;
	const uint64_t bufferBits = otherStream.GetBufferBits();
	if (otherStream.GetWritesAllowed())
	{
		m_stream = CBitStream(&m_payload.m_dummy, bufferBits, true);
	}
	else
	{
		m_stream = CBitStream(&m_payload.m_dummy, bufferBits, false);
	}
	CRY_ASSERT(m_stream.GetWritesAllowed() == otherStream.GetWritesAllowed());
	m_stream.SetBitPos(otherStream.GetBitPos());
}

void CPacket::ResetForSend(EPacketType frameType)
{
	m_stream.~CBitStream();
	new (this) CPacket(frameType);
}

void CPacket::ResetForRecv()
{
	m_stream = CBitStream();
	std::memset(&m_payload, 0, sizeof(m_payload));
	m_receivedBytes = -1;
	m_header.m_projectId = PROJECT_ID;
	m_header.m_frameTypeId = NUM_PACKET_TYPES;
	m_header.m_flags = 0;
	m_header.m_keyIndex = 0;
	m_header.m_token = 0;
}

CPacket::SSendBufferInfo CPacket::GetSendInfo() const
{
	if (m_header.m_frameTypeId >= static_cast<uint8_t>(NUM_PACKET_TYPES))
	{
		return SSendBufferInfo{};
	}

	if (m_stream.GetOverflowed())
	{
		CRY_ASSERT(false, "Can't send overflowed packets");
		return SSendBufferInfo{};
	}

	size_t totalBytes = ((m_stream.GetBitPos() + 7) >> 3) + sizeof(SPacketHeader);
	if (IsEncrypted())
	{
		totalBytes += sizeof(UFooter::m_encryption);
	}
	else if (HasChecksum())
	{
		totalBytes += sizeof(UFooter::m_checksum);
	}

	SSendBufferInfo info;
	info.m_pBuffer = reinterpret_cast<const uint8_t*>(&m_header);
	info.m_numBytes = totalBytes;
	return info;
}

CPacket::SRecvBufferInfo CPacket::GetRecvInfo()
{
	SRecvBufferInfo info;
	info.m_pBuffer = reinterpret_cast<uint8_t*>(&m_header);
	info.m_maxBytes = MAX_WIRE_BYTES;
	return info;
}

bool CPacket::InitAfterRecv(int receivedBytes)
{
	if (static_cast<uint32_t>(receivedBytes) > MAX_WIRE_BYTES)
	{
		CRY_ASSERT(false, "Receive overflowed maximum packet capacity");
		return false;
	}

	if (static_cast<uint32_t>(receivedBytes) < sizeof(SPacketHeader))
	{
		return false;
	}

	uint32_t streamBytes = static_cast<uint32_t>(receivedBytes) - sizeof(SPacketHeader);
	if (IsEncrypted())
	{
		if (streamBytes < sizeof(UFooter::m_encryption))
		{
			return false;
		}
		streamBytes -= sizeof(UFooter::m_encryption);
	}
	else if (HasChecksum())
	{
		if (streamBytes < sizeof(UFooter::m_checksum))
		{
			return false;
		}
		streamBytes -= sizeof(UFooter::m_checksum);
	}

	if (m_header.m_frameTypeId >= static_cast<uint8_t>(NUM_PACKET_TYPES))
	{
		return false;
	}

	m_receivedBytes = receivedBytes;
	return ReInitStreamForRecv(streamBytes);
}

bool CPacket::LockStreamForSend(uint32_t streamBytes)
{
	if (streamBytes > MAX_STREAM_BYTES)
	{
		CRY_ASSERT(false, "Send packet stream of %u bytes overflowed maximum capacity of %Iu bytes", streamBytes, MAX_STREAM_BYTES);
		return false;
	}

	const uint64_t streamBits = static_cast<uint64_t>(streamBytes) * 8;
	m_stream = CBitStream(&m_payload.m_dummy, streamBits, false);
	CRY_ASSERT(!m_stream.GetWritesAllowed());
	m_stream.SetBitPos(streamBits);
	CRY_ASSERT(!m_stream.GetOverflowed());
	return true;
}

bool CPacket::ReInitStreamForRecv(uint32_t streamBytes)
{
	if (streamBytes > MAX_STREAM_BYTES)
	{
		CRY_ASSERT(false, "Recv packet stream of %u bytes overflowed maximum capacity of %Iu bytes. Packet flags %u", streamBytes, MAX_STREAM_BYTES, m_header.m_flags);
		return false;
	}

	CRY_ASSERT(m_stream.GetBitPos() == 0, "Should only re-init stream before reading any data");
	m_stream = CBitStream(&m_payload.m_dummy, static_cast<uint64_t>(streamBytes) * 8, false);
	CRY_ASSERT(m_stream.GetBitPos() == 0, "Re-init stream should reset packet to start or stream");
	return true;
}

bool CPacket::EncryptToPacket(const UPayload& sourcePlaintext, uint32_t sourcePlaintextBytes, SInitVector& iv, ICrypto* pEncrypter)
{
	CRY_PROFILE_FUNCTION(PROFILE_NETWORK);
	CRY_ASSERT(IsEncrypted());

	if (pEncrypter == nullptr || sourcePlaintextBytes == 0 || sourcePlaintextBytes > MAX_STREAM_BYTES)
	{
		return false;
	}

	pEncrypter->Reset();
	pEncrypter->AddIV(reinterpret_cast<const uint8_t*>(&iv));

	SPacketHeader aadHeader = m_header;
	aadHeader.m_flags &= 7u;
	aadHeader.m_token = 0;
	pEncrypter->AddAAD(reinterpret_cast<const uint8_t*>(&aadHeader), sizeof(aadHeader));

	pEncrypter->Encrypt(&sourcePlaintext.m_dummy, &m_payload.m_dummy, sourcePlaintextBytes);

	const uint64_t ivOffset = iv.m_counter;
	iv.m_counter = ivOffset + 1;
	std::memcpy(&m_payload.m_buffer[sourcePlaintextBytes], &ivOffset, sizeof(ivOffset));

	pEncrypter->Done(&m_payload.m_buffer[sourcePlaintextBytes + sizeof(ivOffset)], 16);

	m_stream.SetBitPos(static_cast<uint64_t>(sourcePlaintextBytes) * 8);
	return !m_stream.GetOverflowed();
}

bool CPacket::DecryptFromPacket(SInitVector& iv, ICrypto* pDecrypter, UPayload& destinationPlaintext, uint32_t& destinationPlaintextBytesOut)
{
	CRY_PROFILE_FUNCTION(PROFILE_NETWORK);
	CRY_ASSERT(IsEncrypted());

	if (pDecrypter == nullptr)
	{
		return false;
	}

	const uint64_t encryptedBytes = (m_stream.GetBufferBits() + 7) >> 3;
	if (encryptedBytes > MAX_STREAM_BYTES)
	{
		return false;
	}

	destinationPlaintextBytesOut = static_cast<uint32_t>(encryptedBytes);
	if (encryptedBytes == 0)
	{
		return true;
	}

	uint64_t ivOffset = 0;
	std::memcpy(&ivOffset, &m_payload.m_buffer[encryptedBytes], sizeof(ivOffset));
	iv.m_counter = ivOffset;

	SPacketHeader aadHeader = m_header;
	aadHeader.m_flags &= 7u;
	aadHeader.m_token = 0;

	pDecrypter->Reset();
	pDecrypter->AddIV(reinterpret_cast<const uint8_t*>(&iv));
	pDecrypter->AddAAD(reinterpret_cast<const uint8_t*>(&aadHeader), sizeof(aadHeader));
	pDecrypter->Decrypt(&m_payload.m_dummy, &destinationPlaintext.m_dummy, destinationPlaintextBytesOut);

	m_header.m_flags &= static_cast<uint8_t>(~ePF_Encrypted);

	uint8_t mac[16] = {};
	pDecrypter->Done(mac, sizeof(mac));
	return std::memcmp(mac, &m_payload.m_buffer[encryptedBytes + sizeof(ivOffset)], sizeof(mac)) == 0;
}

bool CPacket::CompressFromPacket(UPayload& destinationCompressed, uint32_t& destinationCompressedBytesOut, SEndpointPacketCompressionStats& compressionStats) const
{
	CRY_PROFILE_FUNCTION(PROFILE_NETWORK);
	CRY_ASSERT(&destinationCompressed != &m_payload, "Cannot compress in-place");
	CRY_ASSERT(!IsCompressed());
	CRY_ASSERT(!IsEncrypted(), "Should always compress before encrypting");

	ILZ4Compressor* pCompressor = gEnv->pSystem->GetLZ4Compressor();
	if (pCompressor == nullptr)
	{
		return false;
	}

	const uint32_t payloadBytes = static_cast<uint32_t>((m_stream.GetBitPos() + 7) >> 3);
	if (payloadBytes != 0)
	{
		const int64_t startTicks = CryGetTicks();
		const int compressedBytes = pCompressor->CompressData(
			reinterpret_cast<const char*>(&m_payload.m_dummy),
			reinterpret_cast<char*>(&destinationCompressed.m_dummy),
			payloadBytes);
		CRY_ASSERT(static_cast<uint32_t>(compressedBytes) <= sizeof(destinationCompressed.m_buffer), "compression buffer overrun");
		if (compressedBytes <= 0)
		{
			return false;
		}
		const int64_t endTicks = CryGetTicks();
		++compressionStats.m_numPackets;
		compressionStats.m_totalTicks += endTicks - startTicks;
		compressionStats.m_compressedBytes += static_cast<uint32_t>(compressedBytes);
		compressionStats.m_uncompressedBytes += payloadBytes;
		destinationCompressedBytesOut = static_cast<uint32_t>(compressedBytes);
	}

	return true;
}

bool CPacket::DecompressToPacket(const UPayload& sourceCompressed, uint32_t sourceCompressedBytes, uint32_t& destinationDecompressedBytesOut, SEndpointPacketCompressionStats& decompressionStats)
{
	CRY_PROFILE_FUNCTION(PROFILE_NETWORK);
	CRY_ASSERT(&sourceCompressed != &m_payload, "Cannot decompress in-place");

	ILZ4Decompressor* pDecompressor = gEnv->pSystem->GetLZ4Decompressor();
	if (pDecompressor == nullptr)
	{
		return false;
	}

	if (sourceCompressedBytes != 0)
	{
		const int64_t startTicks = CryGetTicks();
		const int decompressedBytes = pDecompressor->DecompressDataEx(
			reinterpret_cast<const char*>(&sourceCompressed.m_dummy),
			reinterpret_cast<char*>(&m_payload.m_dummy),
			sourceCompressedBytes,
			static_cast<uint32_t>(sizeof(m_payload.m_buffer)));
		if (decompressedBytes < 0)
		{
			return false;
		}
		const int64_t endTicks = CryGetTicks();
		decompressionStats.m_totalTicks += endTicks - startTicks;
		++decompressionStats.m_numPackets;
		decompressionStats.m_compressedBytes += sourceCompressedBytes;
		decompressionStats.m_uncompressedBytes += static_cast<uint32_t>(decompressedBytes);
		destinationDecompressedBytesOut = static_cast<uint32_t>(decompressedBytes);
	}
	else
	{
		destinationDecompressedBytesOut = 0;
	}

	m_header.m_flags &= static_cast<uint8_t>(~ePF_Compressed);
	return true;
}

bool CPacket::Encrypt(SInitVector& iv, ICrypto* pEncrypter)
{
	if (IsEncrypted())
	{
		return true;
	}

	const uint32_t payloadBytes = static_cast<uint32_t>((m_stream.GetBitPos() + 7) >> 3);
	if (payloadBytes == 0)
	{
		return true;
	}

	m_header.m_flags |= ePF_Encrypted;
	if (!EncryptToPacket(m_payload, payloadBytes, iv, pEncrypter))
	{
		m_header.m_flags &= static_cast<uint8_t>(~ePF_Encrypted);
		return false;
	}

	return true;
}

bool CPacket::CompressAndEncrypt(SEndpointPacketCompressionStats& compressionStats, SInitVector& iv, ICrypto* pEncrypter)
{
	CRY_PROFILE_FUNCTION(PROFILE_NETWORK);

	if (IsEncrypted())
	{
		return true;
	}

	const uint32_t payloadBytes = static_cast<uint32_t>((m_stream.GetBitPos() + 7) >> 3);
	if (payloadBytes == 0)
	{
		return true;
	}

	if (IsCompressed())
	{
		return Encrypt(iv, pEncrypter);
	}

	const CNetCVars& cvars = CNetCVars::Get();
	if (cvars.net_compress_packets == 0 || payloadBytes < static_cast<uint32_t>(cvars.net_compress_packet_threshold))
	{
		return Encrypt(iv, pEncrypter);
	}

	UPayload compressedPayload;
	uint32_t compressedBytes = 0;
	if (!CompressFromPacket(compressedPayload, compressedBytes, compressionStats))
	{
		return false;
	}

	if (compressedBytes >= payloadBytes)
	{
		return Encrypt(iv, pEncrypter);
	}

	m_header.m_flags |= static_cast<uint8_t>(ePF_Compressed | ePF_Encrypted);
	if (!EncryptToPacket(compressedPayload, compressedBytes, iv, pEncrypter))
	{
		m_header.m_flags &= static_cast<uint8_t>(~(ePF_Compressed | ePF_Encrypted));
		return false;
	}

	return LockStreamForSend(compressedBytes);
}

bool CPacket::DecryptAndDecompress(SInitVector& iv, ICrypto* pDecrypter, SEndpointPacketCompressionStats& decompressionStats)
{
	CRY_PROFILE_FUNCTION(PROFILE_NETWORK);

	const bool isCompressed = IsCompressed();
	if (IsEncrypted())
	{
		if (!isCompressed)
		{
			uint32_t plaintextBytes = 0;
			return DecryptFromPacket(iv, pDecrypter, m_payload, plaintextBytes);
		}

		UPayload tempPlaintext;
		uint32_t plaintextBytes = 0;
		if (!DecryptFromPacket(iv, pDecrypter, tempPlaintext, plaintextBytes))
		{
			return false;
		}

		uint32_t decompressedBytes = 0;
		if (!DecompressToPacket(tempPlaintext, plaintextBytes, decompressedBytes, decompressionStats))
		{
			return false;
		}

		return ReInitStreamForRecv(decompressedBytes);
	}

	if (isCompressed)
	{
		const uint32_t compressedBytes = static_cast<uint32_t>((m_stream.GetBufferBits() + 7) >> 3);
		UPayload tempCompressed;
		std::memcpy(&tempCompressed, &m_payload, compressedBytes);
		uint32_t decompressedBytes = compressedBytes;
		if (!DecompressToPacket(tempCompressed, compressedBytes, decompressedBytes, decompressionStats))
		{
			return false;
		}

		return ReInitStreamForRecv(decompressedBytes);
	}

	return true;
}
