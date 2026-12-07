#pragma once

#include <cstdint>

enum class EHostType
{
	Invalid = 0,
	Replicant = 1,
	GameServer = 2,
	GameClient = 3,
	NUM_TYPES = 4,
};

const char* GetHostTypeAsString(EHostType hostType);
