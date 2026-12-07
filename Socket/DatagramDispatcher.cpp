#include "StdAfx.h"
#include "DatagramDispatcher.h"

void CDatagramDispatcher::OnPacket(CTimeValue asyncRecvTime, IDatagramSocket& socket, const CNetAddress& from, std::unique_ptr<CPacket>&& pPacket)
{
	if (m_pListener != nullptr)
	{
		m_pListener->OnPacket(asyncRecvTime, socket, from, std::move(pPacket));
	}
}

void CDatagramDispatcher::OnSocketRecvError(IDatagramSocket& socket, const CNetAddress& from, SDisconnectionInfo&& disconnection)
{
	if (m_pListener != nullptr)
	{
		m_pListener->OnSocketRecvError(socket, from, std::move(disconnection));
	}
}

void CDatagramDispatcher::OnWritable(IDatagramSocket& socket)
{
	if (m_pListener != nullptr)
	{
		m_pListener->OnWritable(socket);
	}
}

void CDatagramDispatcher::RegisterListener(IDatagramListener* pListener)
{
	if (pListener == nullptr)
	{
		CRY_ASSERT_MESSAGE(false, "Should not pass null listener. Supply valid parameter or call UnregisterListener instead");
		return;
	}

	if (m_pListener != nullptr)
	{
		CRY_ASSERT_MESSAGE(m_pListener == pListener, "Listener is already assigned. A CDatagramDispatcher can only have one listener");
		return;
	}

	m_pListener = pListener;
}

void CDatagramDispatcher::UnregisterListener(IDatagramListener* pListener)
{
	if (pListener == nullptr)
	{
		CRY_ASSERT_MESSAGE(false, "Should not pass null listener. Supply valid parameter");
		return;
	}

	if (m_pListener == pListener)
	{
		m_pListener = nullptr;
	}
	else
	{
		CRY_ASSERT_MESSAGE(false, "Should only pass the previously registered listener");
	}
}
