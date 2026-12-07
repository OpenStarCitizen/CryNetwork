#include "StdAfx.h"
#include "ReplicationMessageQueue.h"

#include <utility>
#include "Gateway/Packet.h"
#include "Multithreading/CigThread.h"
#include "RMQ/Stats.h"
#include "StartupConfig/CigStartupConfig.h"

CReplicationMessageQueue::CReplicationMessageQueue(const cig::rmq::SConnectionInfo& connectionInfo)
	: m_connectionInfo(&connectionInfo)
	, m_stats(connectionInfo)
	, m_deliveryNotifier(connectionInfo)
	, m_sender(connectionInfo, m_stats, m_deliveryNotifier)
	, m_writer(connectionInfo, m_stats, m_sender)
	, m_reader(connectionInfo, m_stats)
	, m_receiver(connectionInfo, m_stats, m_reader)
{
}

CReplicationMessageQueue::~CReplicationMessageQueue() = default;

void CReplicationMessageQueue::UpdateMetrics()
{
	cig::rmq::CStats::SThreadLocalStore::UpdateMetrics();
	if (ICigStartupConfig::GetConfig<SRMQStatsConfig>().logging_thread.GetValue() != 0)
	{
		if (!cig::rmq::CStats::s_loggingAggregator.m_bThreadRunning)
		{
			SThreadDescription threadDesc;
			threadDesc.sName = "RMQ Stats Logging";
			threadDesc.nProfileImportance = EProfileImportance::FrameOverview;
			threadDesc.nStackSize = 4096;
			threadDesc.eThreadPriority = static_cast<EThreadPriority>(BELOW_NORMAL | LOWEST);
			threadDesc.eCPUTopologyClass = 2;
			threadDesc.eClusterIdx[0] = -1;
			threadDesc.bUseHugePageStackIfSupported = true;
			cigSpawnThread(threadDesc, cig::rmq::CStats::s_loggingAggregator, &cig::rmq::CStats::SLoggingAggregator::ThreadLoop);
			cig::rmq::CStats::s_loggingAggregator.m_bThreadRunning = true;
		}
	}
	else
	{
		cig::rmq::CStats::s_loggingAggregator.UpdateLogging();
	}
}

cig::rmq::ESendResult CReplicationMessageQueue::AddMsg(
	const cig::rmq::SAddMsgContext& msg,
	size_t estimatedMinMsgBytes,
	cig::rmq::TMsgDeliveryCallback&& callback)
{
	const cig::rmq::ESendResult result = m_writer.AddMsg(msg, estimatedMinMsgBytes, std::move(callback));
	if (result == cig::rmq::ESendResult::Dropped && callback)
	{
		cig::rmq::TMsgDeliveryCallbackStorage callbacks;
		callbacks.push_back(std::move(callback));
		m_deliveryNotifier.AddPacketDelivery(false, std::move(callbacks));
	}
	return result;
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationMessageQueue::OnRecvPacket(
	CTimeValue asyncRecvTime,
	std::unique_ptr<CPacket>&& packet)
{
	if (packet != nullptr)
	{
		if (packet->GetFrameType() == EPacketType::ReplicationData)
		{
			return m_receiver.OnRecvData(asyncRecvTime, std::move(packet));
		}
		if (packet->GetFrameType() == EPacketType::ReplicationAck)
		{
			return m_sender.OnRecvAck(asyncRecvTime, std::move(packet));
		}
	}
	return CigOptionalErrorResult<SDisconnectionInfo>::Success();
}

bool CReplicationMessageQueue::SendAcks(CNetChannel& channel)
{
	return m_receiver.SendAcks(channel);
}

cig::rmq::TSendPacketsResult CReplicationMessageQueue::SendPackets(CNetChannel& channel)
{
	m_writer.Flush();
	return m_sender.SendPackets(channel);
}

cig::rmq::TMsgDispatchResult CReplicationMessageQueue::DispatchRecvMsgs(
	const cig::rmq::TMsgDispatchCallback& dispatchCallback)
{
	return m_reader.DispatchRecvMsgs(dispatchCallback);
}

void CReplicationMessageQueue::InvokeDeliveryCallbacks()
{
	m_deliveryNotifier.InvokeDeliveryCallbacks();
}
