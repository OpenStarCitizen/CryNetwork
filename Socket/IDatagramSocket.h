#pragma once

#include "NetAddress.h"
#include "SocketResult.h"
#include <CryString/CryFixedString.h>
#include <CrySystem/TimeValue.h>
#include <cstdint>
#include <memory>

class CPacket;
struct IDatagramSocket;
struct SDisconnectionInfo;

enum ESocketFlags : int32_t
{
	eSF_ReuseAddr = 0x1,
	eSF_ExclusiveAddr = 0x2,
};

struct IDatagramListener
{
	virtual ~IDatagramListener() = default;
	virtual void OnPacket(CTimeValue asyncRecvTime, IDatagramSocket& socket, const CNetAddress& from, std::unique_ptr<CPacket>&& pPacket) = 0;
	virtual void OnSocketRecvError(IDatagramSocket& socket, const CNetAddress& from, SDisconnectionInfo&& disconnection) = 0;
	virtual void OnWritable(IDatagramSocket& socket) = 0;
};

struct IDatagramSocket : public IDatagramListener, public std::enable_shared_from_this<IDatagramSocket>
{
	virtual void RegisterListener(IDatagramListener* pListener) = 0;
	virtual void UnregisterListener(IDatagramListener* pListener) = 0;
	virtual uint16_t GetBoundPort() const = 0;
	virtual CNetAddress GetBoundAddress() const = 0;
	virtual CryStackStringT<char, 512> GetBoundAddressString() const = 0;
	virtual ESocketResult Send(const CPacket& packet, const CNetAddress& to) = 0;
};

using IDatagramSocketPtr = std::shared_ptr<IDatagramSocket>;
