#pragma once

#include <cstdint>

struct SEndpointPacketCompressionStats
{
	int64_t m_totalTicks = 0;
	uint32_t m_numPackets = 0;
	uint32_t m_compressedBytes = 0;
	uint32_t m_uncompressedBytes = 0;
};
