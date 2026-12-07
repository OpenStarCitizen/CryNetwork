#pragma once

struct INetDumpLogger
{
	virtual ~INetDumpLogger() = default;
	virtual void Log(const char* format, ...) = 0;
};
