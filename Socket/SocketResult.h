#pragma once

#include <cstdint>

enum class ESocketResult : int32_t
{
	Success = 0,
	WouldBlock = 10035,
};

const char* SocketResultToString(int errorCode);
inline const char* SocketResultToString(ESocketResult result)
{
	return SocketResultToString(static_cast<int>(result));
}
