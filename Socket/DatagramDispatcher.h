#pragma once

#include "IDatagramSocket.h"

class CDatagramDispatcher : public IDatagramSocket
{
public:
	void OnPacket(CTimeValue asyncRecvTime, IDatagramSocket& socket, const CNetAddress& from, std::unique_ptr<CPacket>&& pPacket) override;
	void OnSocketRecvError(IDatagramSocket& socket, const CNetAddress& from, SDisconnectionInfo&& disconnection) override;
	void OnWritable(IDatagramSocket& socket) override;

	void RegisterListener(IDatagramListener* pListener) override;
	void UnregisterListener(IDatagramListener* pListener) override;

private:
	IDatagramListener* m_pListener = nullptr;
};
