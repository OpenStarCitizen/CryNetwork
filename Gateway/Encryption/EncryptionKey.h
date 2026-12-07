#pragma once

#include <cstddef>
#include <cstdint>

struct SEncryptionKey
{
	static constexpr size_t KEY_SIZE = 16;
	uint8_t key[KEY_SIZE];
};
