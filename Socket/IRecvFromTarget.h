#pragma once

#include <winsock2.h>

struct IRecvFromTarget
{
	virtual ~IRecvFromTarget() = default;
	virtual SOCKET GetSocket() const = 0;
	virtual bool GetWaitWritable() const = 0;
	virtual void ClearWaitWritable() = 0;
	virtual void QueueRecvJob() = 0;
};
