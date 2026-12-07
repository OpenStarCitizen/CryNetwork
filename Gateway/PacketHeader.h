#pragma once

#include "AdmissionToken.h"
#include <cstdint>

enum EPacketType : int32_t
{
	ConnectRequest = 0,
	ConnectAck = 1,
	KeepAlive = 2,
	Ping = 3,
	Pong = 4,
	Disconnect = 5,
	DisconnectAck = 6,
	ReplicationData = 7,
	ReplicationAck = 8,
	AntiCheatServer = 9,
	AntiCheatClient = 10,
	NUM_PACKET_TYPES = 11
};

struct SPacketHeader
{
	uint8_t m_projectId = 0;
	uint8_t m_frameTypeId = 0;
	uint8_t m_flags = 0;
	uint8_t m_keyIndex = 0;
	TAdmissionToken m_token = 0;
};
