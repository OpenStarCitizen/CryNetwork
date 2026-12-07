#pragma once

#include "AdmissionToken.h"
#include "EndpointPacketCompressionStats.h"
#include "Encryption/ICrypto.h"
#include "PacketHeader.h"
#include <cstddef>
#include <cstdint>
#include <memory>

class CNetAddress;

#pragma pack(push, 4)
struct SInitVector
{
	uint32_t m_fixed = 0;
	uint64_t m_counter = 0;
};
#pragma pack(pop)

class CPacket
{
public:
	static constexpr uint8_t PROJECT_ID = 92;
	static constexpr size_t MAX_STREAM_BYTES = 1392;
	static constexpr size_t MAX_PAYLOAD_BYTES = 1416;
	static constexpr size_t MAX_WIRE_BYTES = sizeof(SPacketHeader) + MAX_PAYLOAD_BYTES;

	enum EPacketFlags : uint8_t
	{
		ePF_Compressed = 1u << 0,
		ePF_Encrypted = 1u << 1,
		ePF_Checksum = 1u << 2
	};

	struct SSendBufferInfo
	{
		const uint8_t* m_pBuffer = nullptr;
		size_t m_numBytes = 0;
	};

	struct SRecvBufferInfo
	{
		uint8_t* m_pBuffer = nullptr;
		size_t m_maxBytes = 0;
	};

	union UPayload
	{
		uint8_t m_dummy;
		uint8_t m_buffer[MAX_PAYLOAD_BYTES];
	};

	union UFooter
	{
		struct
		{
			uint32_t m_checksum;
		} m_checksum;

		struct
		{
			uint64_t m_ivOffset;
			uint8_t m_mac[16];
		} m_encryption;
	};

	static void* operator new(size_t size);
	static void operator delete(void* ptr);

	explicit CPacket(EPacketType frameType)
		: m_stream(&m_payload.m_dummy, MAX_STREAM_BYTES * 8, true)
		, m_receivedBytes(-1)
	{
		m_header.m_projectId = PROJECT_ID;
		m_header.m_frameTypeId = static_cast<uint8_t>(frameType);
		m_header.m_flags = 0;
		m_header.m_keyIndex = 0;
		m_header.m_token = 0;
		CRY_ASSERT(GetFrameType() < static_cast<EPacketType>(NUM_PACKET_TYPES));
	}

	CPacket(const CPacket& other);

	void ResetForSend(EPacketType frameType);
	void ResetForRecv();

	SSendBufferInfo GetSendInfo() const;
	SRecvBufferInfo GetRecvInfo();
	bool InitAfterRecv(int receivedBytes);

	bool Encrypt(SInitVector& iv, ICrypto* pEncrypter);
	bool CompressAndEncrypt(SEndpointPacketCompressionStats& compressionStats, SInitVector& iv, ICrypto* pEncrypter);
	bool DecryptAndDecompress(SInitVector& iv, ICrypto* pDecrypter, SEndpointPacketCompressionStats& decompressionStats);

	CBitStream& GetStream()
	{
		return m_stream;
	}

	const CBitStream& GetStream() const
	{
		return m_stream;
	}

	int GetReceivedBytes() const
	{
		return m_receivedBytes;
	}

	SPacketHeader& GetHeader()
	{
		return m_header;
	}

	const SPacketHeader& GetHeader() const
	{
		return m_header;
	}

	EPacketType GetFrameType() const
	{
		return static_cast<EPacketType>(m_header.m_frameTypeId);
	}

	bool IsCompressed() const
	{
		return (m_header.m_flags & ePF_Compressed) != 0;
	}

	bool IsEncrypted() const
	{
		return (m_header.m_flags & ePF_Encrypted) != 0;
	}

	bool HasChecksum() const
	{
		return (m_header.m_flags & ePF_Checksum) != 0;
	}

	UPayload& GetPayload()
	{
		return m_payload;
	}

	const UPayload& GetPayload() const
	{
		return m_payload;
	}

private:
	bool LockStreamForSend(uint32_t streamBytes);
	bool ReInitStreamForRecv(uint32_t streamBytes);

	bool EncryptToPacket(const UPayload& sourcePlaintext, uint32_t sourcePlaintextBytes, SInitVector& iv, ICrypto* pEncrypter);
	bool DecryptFromPacket(SInitVector& iv, ICrypto* pDecrypter, UPayload& destinationPlaintext, uint32_t& destinationPlaintextBytesOut);
	bool CompressFromPacket(UPayload& destinationCompressed, uint32_t& destinationCompressedBytesOut, SEndpointPacketCompressionStats& compressionStats) const;
	bool DecompressToPacket(const UPayload& sourceCompressed, uint32_t sourceCompressedBytes, uint32_t& destinationDecompressedBytesOut, SEndpointPacketCompressionStats& decompressionStats);

	CBitStream m_stream;
	int m_receivedBytes = -1;
	SPacketHeader m_header;
	UPayload m_payload;
};

using CPacketPtr = std::unique_ptr<CPacket>;
