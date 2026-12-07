#pragma once

#include <memory>

#include "RMQ/CommonDefs.h"
#include "RMQ/DeliveryNotifier.h"
#include "RMQ/Reader.h"
#include "RMQ/Receiver.h"
#include "RMQ/Sender.h"
#include "RMQ/Stats.h"
#include "RMQ/Writer.h"

class CNetChannel;
class CPacket;

class CReplicationMessageQueue
{
public:
	explicit CReplicationMessageQueue(const cig::rmq::SConnectionInfo& connectionInfo);
	~CReplicationMessageQueue();

	static void UpdateMetrics();

	cig::rmq::ESendResult AddMsg(
		const cig::rmq::SAddMsgContext& msg,
		size_t estimatedMinMsgBytes,
		cig::rmq::TMsgDeliveryCallback&& callback);

	CigOptionalErrorResult<SDisconnectionInfo> OnRecvPacket(CTimeValue asyncRecvTime, std::unique_ptr<CPacket>&& packet);
	bool SendAcks(CNetChannel& channel);
	cig::rmq::TSendPacketsResult SendPackets(CNetChannel& channel);
	cig::rmq::TMsgDispatchResult DispatchRecvMsgs(const cig::rmq::TMsgDispatchCallback& dispatchCallback);
	void InvokeDeliveryCallbacks();

private:
	const cig::rmq::SConnectionInfo* m_connectionInfo = nullptr;
	cig::rmq::CStats m_stats;
	cig::rmq::CDeliveryNotifier m_deliveryNotifier;
	cig::rmq::CSender m_sender;
	cig::rmq::CWriter m_writer;
	cig::rmq::CReader m_reader;
	cig::rmq::CReceiver m_receiver;
};
