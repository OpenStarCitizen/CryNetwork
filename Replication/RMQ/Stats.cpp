#include "StdAfx.h"
#include "Stats.h"

#include <algorithm>
#include <cstring>
#include <limits>
#include <random>
#include <thread>
#include <utility>

#include "CryAssert.h"
#include "CrySystem/ISystem.h"
#include "CryThreading/CigThread.h"
#include "CryTrace/CigTrace.h"
#include "Profiling/CigProfile.h"
#include "Replication/ReplicationDefs.h"
#include "Replication/ReplicationViewNetworked.h"

SRMQStatsConfig::SRMQStatsConfig(StartupConfig::IConfigManager* pManager)
	: StartupConfig::IConfig(pManager, "net_rmq", "stats", "RMQ Stats Configuration")
	, spin_lock_loops(this, "spin_lock_loops", "", 100)
	, logging_enabled(this, "logging_enabled", "", 1)
	, logging_max_burst(this, "logging_max_burst", "", 100)
	, logging_rate(this, "logging_rate", "", 100.0f)
	, logging_flush_promotion(this, "logging_flush_promotion", "", 1)
	, logging_initial_priority(this, "logging_initial_priority", "", 0)
	, logging_interval_info(this, "logging_interval_info", "", 120.0f)
	, logging_interval_notice(this, "logging_interval_notice", "", 30.0f)
	, logging_interval_warning(this, "logging_interval_warning", "", 10.0f)
	, logging_decay_notice(this, "logging_decay_notice", "", 10)
	, logging_decay_warning(this, "logging_decay_warning", "", 5)
	, logging_thread(this, "logging_thread", "", 0)
	, logging_sleep(this, "logging_sleep", "", 30)
{
}

static StartupConfig::SAutoRegisterConfig<SRMQStatsConfig> g_AutoRegConfigSRMQStatsConfig;

namespace cig
{
	namespace rmq
	{
		namespace
		{
			const uint32_t kNumNetMsgTypes = 57;
			const uint32_t kNumMsgSubStats = 6;
			const uint32_t kNumGaugeStats = EGaugeStats::ReceiverPacketsInQueue + 1;
			const uint32_t kNumCounterStats = ECounterStats::ReceiverNAcksSent + 1;
			const uint32_t kNumSumAndCountStats = ESumAndCountStats::ReceiverAckPacketsSent + 1;
			const uint32_t kNumTimingStats = ETimingStats::END;
			const uint32_t kBufferIndexMask = 0x1u;
			const uint32_t kDirtyBit = 0x2u;
			const uint32_t kDeleteMeBit = 0x4u;
			const uint32_t kWriterCountBitMask = 0x3FFFu;
			const uint32_t kWriterCountShift0 = 3u;
			const uint32_t kWriterCountShift1 = 17u;
			const int32_t kWriterCountStep0 = 8;
			const int32_t kWriterCountStep1 = 0x20000;

			std::map<std::string, std::string> AddLabels(
				std::map<std::string, std::string> labels,
				EHostType remoteHostType)
			{
				labels.emplace("remoteHost", GetHostTypeAsString(remoteHostType));
				return labels;
			}

			float GetLoggingInterval(ELogPriority priority)
			{
				const SRMQStatsConfig& rConfig = gEnv->pStartupConfig->GetConfig<SRMQStatsConfig>();
				float interval = rConfig.logging_interval_info.m_value;

				switch (priority)
				{
				case static_cast<ELogPriority>(0):
					interval = rConfig.logging_interval_info.m_value;
					break;
				case ELogPriority::Notice:
					interval = rConfig.logging_interval_notice.m_value;
					break;
				case static_cast<ELogPriority>(2):
					interval = rConfig.logging_interval_warning.m_value;
					break;
				default:
					CRY_ASSERT_MESSAGE(false, "Unknown logging priority %d. Will treat as Info", static_cast<int>(priority));
					interval = rConfig.logging_interval_info.m_value;
					break;
				}

				return std::clamp(interval, 0.1f, 1000.0f);
			}

			uint32_t GetDecayThreshold(ELogPriority priority)
			{
				const SRMQStatsConfig& rConfig = gEnv->pStartupConfig->GetConfig<SRMQStatsConfig>();
				switch (priority)
				{
				case static_cast<ELogPriority>(0):
					return std::numeric_limits<uint32_t>::max();
				case ELogPriority::Notice:
					return static_cast<uint32_t>(rConfig.logging_decay_notice.m_value);
				case static_cast<ELogPriority>(2):
					return static_cast<uint32_t>(rConfig.logging_decay_warning.m_value);
				default:
					CRY_ASSERT_MESSAGE(false, "Unknown logging priority %d. Will treat as Info", static_cast<int>(priority));
					return std::numeric_limits<uint32_t>::max();
				}
			}

			ESeverity GetTraceSeverity(ELogPriority priority)
			{
				switch (priority)
				{
				case static_cast<ELogPriority>(0):
					return static_cast<ESeverity>(6);
				case ELogPriority::Notice:
					return static_cast<ESeverity>(5);
				case static_cast<ELogPriority>(2):
					return static_cast<ESeverity>(4);
				default:
					CRY_ASSERT_MESSAGE(false, "Unknown logging priority %d. Will treat as Info", static_cast<int>(priority));
					return static_cast<ESeverity>(6);
				}
			}
		}

		const char* const g_counterNames[ECounterStats::ReceiverNAcksSent + 1] =
		{
			"SenderBacklogQueueDroppedPackets",
			"SenderAcksReceived",
			"SenderNAcksReceived",
			"SenderPacketsAckedDelivered",
			"SenderPacketsNAckedExpired",
			"SenderPacketsLeastUnackedDelivered",
			"SenderPacketsLeastUnackedExpired",
			"ReceiverNewPackets",
			"ReceiverDuplicatePackets",
			"ReceiverTooLatePackets",
			"ReceiverTooFarAheadPackets",
			"ReceiverNoHeaderPackets",
			"ReceiverBadHeaderPackets",
			"ReceiverGoodputPackets",
			"ReceiverResendPackets",
			"ReceiverMissingPackets",
			"ReceiverAcksSent",
			"ReceiverNAcksSent",
		};

		const char* const g_msgBytesNames[EMsgStats::ReaderFragmentedMsg + 1] =
		{
			"WriterReserializedMsgBytes",
			"WriterUnfragmentedMsgBytes",
			"WriterStackFragmentedMsgBytes",
			"WriterHeapFragmentedMsgBytes",
			"ReaderUnfragmentedMsgBytes",
			"ReaderFragmentedMsgBytes",
		};

		const char* const g_msgCountNames[EMsgStats::ReaderFragmentedMsg + 1] =
		{
			"WriterReserializedMsgCount",
			"WriterUnfragmentedMsgCount",
			"WriterStackFragmentedMsgCount",
			"WriterHeapFragmentedMsgCount",
			"ReaderUnfragmentedMsgCount",
			"ReaderFragmentedMsgCount",
		};

		const char* const g_sumCountBytesNames[4] =
		{
			"SenderReliablePacketsBytesPerSecond",
			"SenderUnreliablePacketsBytesPerSecond",
			"SenderResentPacketsBytesPerSecond",
			"ReceiverAckPacketsSentBytesPerSecond",
		};

		const char* const g_sumCountCountNames[4] =
		{
			"SenderReliablePacketsCountPerSecond",
			"SenderUnreliablePacketsCountPerSecond",
			"SenderResentPacketsCountPerSecond",
			"ReceiverAckPacketsSentCountPerSecond",
		};

		const char* const g_timingNames[ETimingStats::END] =
		{
			"WriterPacketWriteDelay",
			"SenderBacklogQueueDelay",
			"SenderSendQueueDeliveryDelay",
			"SenderSendQueueExpiryDelay",
			"SenderPingDelay",
			"SenderResendDelay",
			"ReceiverDelayRead",
			"ReceiverTimeSinceLastAckSent",
		};

		SInterlockedLinkedListHeader CStats::SThreadLocalStore::s_dirtyLists[4]{};
		eastl::vector<CStats::SThreadLocalStore*> CStats::SThreadLocalStore::s_debugInstances;
		thread_local CStats::SThreadLocalStore::STlsSlotsByHostType CStats::SThreadLocalStore::tls_instancesByHostType{};
		CStats::SLoggingAggregator CStats::s_loggingAggregator{};
		CIGCriticalSection CStats::CMetrics::m_lock;
		std::unique_ptr<CStats::CMetrics> CStats::CMetrics::s_instancesByHostType[4];

		void CStats::SStatsStore::Accumulate(const SStatsStore& other)
		{
			for (uint32_t i = 0; i < kNumGaugeStats; ++i)
			{
				m_gauges[i] += other.m_gauges[i];
			}

			for (uint32_t i = 0; i < kNumCounterStats; ++i)
			{
				m_counters[i] += other.m_counters[i];
			}

			for (uint32_t i = 0; i < kNumSumAndCountStats; ++i)
			{
				m_sumAndCountPairs[i].m_count += other.m_sumAndCountPairs[i].m_count;
				m_sumAndCountPairs[i].m_total += other.m_sumAndCountPairs[i].m_total;
			}

			for (uint32_t i = 0; i < kNumTimingStats; ++i)
			{
				m_timings[i].m_count += other.m_timings[i].m_count;
				m_timings[i].m_total += other.m_timings[i].m_total;
			}
		}

		CStats::SStatsData::SStatsData()
			: m_state(0)
		{
			pNext = nullptr;
			std::memset(m_stats, 0, sizeof(m_stats));
		}

		uint32_t CStats::SStatsData::FlipBufferAndWaitForWriters(int spinLockLoops)
		{
			const uint32_t oldState = static_cast<uint32_t>(
				_InterlockedXor(reinterpret_cast<volatile long*>(&m_state), static_cast<long>(kBufferIndexMask | kDirtyBit)));
			const uint32_t shift = ((oldState & kBufferIndexMask) != 0) ? kWriterCountShift1 : kWriterCountShift0;

			CIG_PROFILE_SCOPE("Wait for writers");

			uint32_t currentState = oldState;
			while (((currentState >> shift) & kWriterCountBitMask) != 0)
			{
				int loops = spinLockLoops;
				while (loops > 0)
				{
					currentState = m_state;
					--loops;
					if (((currentState >> shift) & kWriterCountBitMask) == 0)
					{
						return oldState;
					}
				}

				uint32_t expectedState = currentState;
				g_cigWaitOnAddressFunc(&m_state, &expectedState, sizeof(m_state), 0xFFFFFFFFu);
				currentState = m_state;
			}

			return oldState;
		}

		CStats::SThreadLocalStore::STlsSlotsByHostType::~STlsSlotsByHostType()
		{
			for (uint32_t i = 0; i < 4; ++i)
			{
				SThreadLocalStore* const pStore = m_slots[i].m_pStore;
				if (pStore != nullptr)
				{
					if (m_slots[i].m_pDeleteMeDirtyList == nullptr)
					{
						CRY_ASSERT_MESSAGE(false, "Memory leak - Did you forget to assign m_pDeleteMeDirtyList?");
					}
					else
					{
						const uint32_t oldState = static_cast<uint32_t>(
							_InterlockedOr(reinterpret_cast<volatile long*>(&pStore->m_state), static_cast<long>(kDirtyBit | kDeleteMeBit)));
						if ((oldState & kDirtyBit) == 0)
						{
							cigInterlockedPushEntry(*m_slots[i].m_pDeleteMeDirtyList, *pStore);
						}
					}
				}
			}
		}

		CStats::SThreadLocalStore& CStats::SThreadLocalStore::Get(EHostType hostType)
		{
			const uint32_t hostTypeIndex = static_cast<uint32_t>(hostType);
			STlsSlot& rSlot = tls_instancesByHostType.m_slots[hostTypeIndex];
			if (rSlot.m_pStore == nullptr)
			{
				CRY_ASSERT(hostTypeIndex < 4u);
				SThreadLocalStore* const pNewStore = new SThreadLocalStore();
				if (pNewStore != nullptr)
				{
					const uint32_t currentThreadId = CryGetCurrentThreadId();
					pNewStore->m_debugThreadId = currentThreadId;
					const SThreadDescription threadDesc = cigGetThreadDescription(currentThreadId);
					pNewStore->m_debugThreadName = threadDesc.sName;
					pNewStore->m_debugIndex = static_cast<uint32_t>(-1);
				}
				rSlot.m_pStore = pNewStore;
				rSlot.m_pDeleteMeDirtyList = &s_dirtyLists[hostTypeIndex];
			}
			return *rSlot.m_pStore;
		}

		void CStats::SThreadLocalStore::UpdateMetrics()
		{
			CIG_PROFILE_FUNCTION(PROFILE_NETWORK);
			const SRMQStatsConfig& rConfig = gEnv->pStartupConfig->GetConfig<SRMQStatsConfig>();
			const int spinLockLoops = rConfig.spin_lock_loops.m_value;
			uint32_t numProcessed = 0;

			for (uint32_t hostTypeIndex = 0; hostTypeIndex < 4; ++hostTypeIndex)
			{
				SInterlockedLinkedListEntry* pNode = cigInterlockedPopWholeList(&s_dirtyLists[hostTypeIndex]);
				if (pNode == nullptr)
				{
					continue;
				}

				SStatsStore accumulated{};
				while (pNode != nullptr)
				{
					SThreadLocalStore* const pStore = static_cast<SThreadLocalStore*>(pNode);
					pNode = pStore->pNext;
					pStore->pNext = nullptr;

					const uint32_t oldState = pStore->FlipBufferAndWaitForWriters(spinLockLoops);
					const uint32_t readIndex = oldState & kBufferIndexMask;
					accumulated.Accumulate(pStore->m_stats[readIndex]);
					std::memset(&pStore->m_stats[readIndex], 0, sizeof(SStatsStore));
					++numProcessed;

					if ((oldState & kDeleteMeBit) != 0)
					{
						delete pStore;
					}
				}

				if (gEnv->pCIGServices != nullptr && gEnv->pCIGServices->GetMetrics() != nullptr)
				{
					CMetrics& rMetrics = CMetrics::Get(static_cast<EHostType>(hostTypeIndex));
					rMetrics.Update(accumulated);
				}
			}

			CIG_PROFILE_TAG("Processed: ", numProcessed);
		}

		CStats::CScopedWriter::CScopedWriter(SStatsData& data, SInterlockedLinkedListHeader& dirtyListHead)
			: m_pStats(nullptr)
			, m_data(&data)
			, m_dirtyListHead(&dirtyListHead)
			, m_index(0)
			, m_addToDirty(false)
		{
			uint32_t expectedState = m_data->m_state;
			while (true)
			{
				m_index = expectedState & kBufferIndexMask;
				const int32_t step = (m_index != 0) ? kWriterCountStep1 : kWriterCountStep0;
				const uint32_t observedState = static_cast<uint32_t>(
					_InterlockedCompareExchange(
						reinterpret_cast<volatile long*>(&m_data->m_state),
						static_cast<long>(expectedState + step),
						static_cast<long>(expectedState)));
				if (observedState == expectedState)
				{
					break;
				}
				expectedState = observedState;
			}
			m_pStats = &data.m_stats[m_index];
		}

		CStats::CScopedWriter::~CScopedWriter()
		{
			const int32_t step = (m_index != 0) ? kWriterCountStep1 : kWriterCountStep0;
			const uint32_t newState = static_cast<uint32_t>(
				_InterlockedExchangeAdd(reinterpret_cast<volatile long*>(&m_data->m_state), -step)) - static_cast<uint32_t>(step);
			const uint32_t shift = (m_index != 0) ? kWriterCountShift1 : kWriterCountShift0;

			if (((newState >> shift) & kWriterCountBitMask) == 0 && (newState & kBufferIndexMask) != m_index)
			{
				g_cigWakeByAddressSingleFunc(&m_data->m_state);
			}

			if ((newState & kDirtyBit) == 0 && m_addToDirty)
			{
				const uint32_t prevState = static_cast<uint32_t>(
					_InterlockedOr(reinterpret_cast<volatile long*>(&m_data->m_state), static_cast<long>(kDirtyBit)));
				if ((prevState & kDirtyBit) == 0)
				{
					CIG_PROFILE_SCOPE("Push stats block");
					cigInterlockedPushEntry(*m_dirtyListHead, *m_data);
				}
			}
		}

		CStats::SLoggingStore::SLoggingStore(const SConnectionInfo& connectionInfo)
			: SStatsData()
			, m_lastLogTime(gEnv->pTimer->GetAsyncTime())
			, m_minNextLogTime(0LL)
			, m_writerPriorityAndDecay(0)
			, m_loggingPriority(static_cast<ELogPriority>(0))
			, m_logIndex(0)
			, m_connectionInfo(connectionInfo)
		{
			std::memset(m_accumulatedGauges, 0, sizeof(m_accumulatedGauges));

			const SRMQStatsConfig& rConfig = gEnv->pStartupConfig->GetConfig<SRMQStatsConfig>();
			const int clampedPriority = std::clamp(rConfig.logging_initial_priority.m_value, 0, 2);
			m_writerPriorityAndDecay = static_cast<uint32_t>(clampedPriority);
			m_loggingPriority = static_cast<ELogPriority>(clampedPriority);

			const double maxInitialDelay = static_cast<double>(GetLoggingInterval(m_loggingPriority));
			std::mt19937 rng(std::random_device{}());
			std::uniform_real_distribution<double> dist(0.0, maxInitialDelay);
			m_minNextLogTime = m_lastLogTime + CTimeValue::FromSeconds(dist(rng));
		}

		void CStats::SLoggingStore::Log(CTimeValue now, uint32_t readIndex)
		{
			SStatsStore& rStats = m_stats[readIndex];

			cigFld::ContentList fields(377);
			static const char* const s_gaugeNames[5] =
			{
				"SenderBacklogQueuePackets",
				"SenderBacklogQueueBytes",
				"SenderSendQueuePackets",
				"SenderSendQueueBytes",
				"ReceiverPacketsInQueue",
			};

			for (uint32_t i = 0; i < kNumGaugeStats; ++i)
			{
				m_accumulatedGauges[i] += rStats.m_gauges[i];
				fields.Add("$$", cigTraceFld_long<cigTraceFldDef_Long>(s_gaugeNames[i], m_accumulatedGauges[i]));
			}

			const float deltaSeconds = static_cast<float>((now - m_lastLogTime).GetSecondsAsDouble());
			const float minValidDelta = std::numeric_limits<float>::epsilon() * 0.5f;

			if (deltaSeconds >= minValidDelta)
			{
				const float invDelta = 1.0f / deltaSeconds;

				for (uint32_t i = 0; i < kNumCounterStats; ++i)
				{
					const uint64_t count = rStats.m_counters[i];
					if (count != 0)
					{
						fields.Add(
							"$$",
							cigTraceFld_float<cigTraceFldDef_Milliseconds>(
								g_counterNames[i],
								static_cast<float>(count) * invDelta));
					}
				}

				SSumAndCountStat totalsByMsgSub[kNumMsgSubStats]{};

				for (uint32_t msgId = 0; msgId < kNumNetMsgTypes; ++msgId)
				{
					cigFld::ContentList msgFields(0);
					const uint32_t baseIndex = msgId * kNumMsgSubStats;

					for (uint32_t sub = 0; sub < kNumMsgSubStats; ++sub)
					{
						const SSumAndCountStat& rPair = rStats.m_sumAndCountPairs[baseIndex + sub];
						if (rPair.m_count != 0)
						{
							totalsByMsgSub[sub].m_count += rPair.m_count;
							totalsByMsgSub[sub].m_total += rPair.m_total;

							msgFields.Add(
								"$$",
								cigTraceFld_float<cigTraceFldDef_Milliseconds>(
									g_msgBytesNames[sub],
									static_cast<float>(rPair.m_total) * invDelta));
							msgFields.Add(
								"$$",
								cigTraceFld_float<cigTraceFldDef_Milliseconds>(
									g_msgCountNames[sub],
									static_cast<float>(rPair.m_count) * invDelta));
						}
					}

					if (!msgFields.Empty())
					{
						const char* const sMsgName = CNetMsgRouter::GetNetMsgTypeName(&CReplicationViewNetworked::s_netMsgRouter, msgId);
						cigTrace(
							static_cast<ESeverity>(6),
							{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(129), static_cast<ETraceTag>(111) },
							"RMQ Msg Stats",
							"logInterval=$$ logIndex=$$ message=$$($$) localHost=$$ remoteHost=$$ connection={$$, $$} session=$$ node_id=$$ playerGEID=$$",
							STraceScope::GetTraceId(),
							cigTraceFld_float<cigTraceFldDef_Seconds>(deltaSeconds),
							cigTraceFld_ulong<cigTraceFldDef_UInt>("LogIndex", m_logIndex),
							cigTraceFld_text<cigTraceFldDef_Name>(sMsgName),
							cigTraceFld_ulong<cigTraceFldDef_UInt>(msgId),
							cigTraceFld_text<cigTraceFldDef_Text>(GetHostTypeAsString(m_connectionInfo.m_localHostType)),
							cigTraceFld_text<cigTraceFldDef_Text>(GetHostTypeAsString(m_connectionInfo.m_remoteHostType)),
							cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionInfo.m_connectionId.GetIndex()),
							cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionInfo.m_connectionId.GetSalt()),
							cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()),
							cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(m_connectionInfo.m_remoteNetworkNodeId),
							cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
							msgFields);
					}
				}

				for (uint32_t sub = 0; sub < kNumMsgSubStats; ++sub)
				{
					if (totalsByMsgSub[sub].m_count != 0)
					{
						fields.Add(
							"$$",
							cigTraceFld_float<cigTraceFldDef_Milliseconds>(
								g_msgBytesNames[sub],
								static_cast<float>(totalsByMsgSub[sub].m_total) * invDelta));
						fields.Add(
							"$$",
							cigTraceFld_float<cigTraceFldDef_Milliseconds>(
								g_msgCountNames[sub],
								static_cast<float>(totalsByMsgSub[sub].m_count) * invDelta));
					}
				}

				for (uint32_t i = 0; i < 4; ++i)
				{
					const SSumAndCountStat& rPair = rStats.m_sumAndCountPairs[ESumAndCountStats::SenderReliablePackets + i];
					if (rPair.m_count != 0)
					{
						fields.Add(
							"$$",
							cigTraceFld_float<cigTraceFldDef_Milliseconds>(
								g_sumCountBytesNames[i],
								static_cast<float>(rPair.m_total) * invDelta));
						fields.Add(
							"$$",
							cigTraceFld_float<cigTraceFldDef_Milliseconds>(
								g_sumCountCountNames[i],
								static_cast<float>(rPair.m_count) * invDelta));
					}
				}
			}

			for (uint32_t i = 0; i < kNumTimingStats; ++i)
			{
				const STimingStat& rTiming = rStats.m_timings[i];
				if (rTiming.m_count != 0)
				{
					const float avgSeconds =
						static_cast<float>(rTiming.m_total.GetSecondsAsDouble()) / static_cast<float>(rTiming.m_count);
					fields.Add(
						"$$",
						cigTraceFld_float<cigTraceFldDef_Milliseconds>(g_timingNames[i], avgSeconds));
				}
			}

			std::memset(&rStats, 0, sizeof(SStatsStore));

			const ESeverity severity = GetTraceSeverity(m_loggingPriority);
			cigTrace(
				severity,
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(129), static_cast<ETraceTag>(111) },
				"RMQ Stats",
				"logInterval=$$ logIndex=$$ localHost=$$ remoteHost=$$ connection={$$, $$} session=$$ node_id=$$ playerGEID=$$",
				STraceScope::GetTraceId(),
				cigTraceFld_float<cigTraceFldDef_Seconds>(deltaSeconds),
				cigTraceFld_ulong<cigTraceFldDef_UInt>("LogIndex", m_logIndex),
				cigTraceFld_text<cigTraceFldDef_Text>(GetHostTypeAsString(m_connectionInfo.m_localHostType)),
				cigTraceFld_text<cigTraceFldDef_Text>(GetHostTypeAsString(m_connectionInfo.m_remoteHostType)),
				cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionInfo.m_connectionId.GetIndex()),
				cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionInfo.m_connectionId.GetSalt()),
				cigTraceFld_text<cigTraceFldDef_SessionId>(m_connectionInfo.m_sessionGuid.c_str()),
				cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(m_connectionInfo.m_remoteNetworkNodeId),
				cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_connectionInfo.m_playerGEID),
				fields);

			m_lastLogTime = now;
			m_minNextLogTime = m_lastLogTime + CTimeValue::FromSeconds(static_cast<double>(GetLoggingInterval(m_loggingPriority)));
			++m_logIndex;
			_InterlockedAdd(reinterpret_cast<volatile long*>(&m_writerPriorityAndDecay), 3);
		}

		void CStats::SLoggingAggregator::ThreadLoop()
		{
			const SRMQStatsConfig& rConfig = gEnv->pStartupConfig->GetConfig<SRMQStatsConfig>();
			while (rConfig.logging_thread.m_value != 0)
			{
				UpdateLogging();
				std::this_thread::sleep_for(std::chrono::milliseconds(rConfig.logging_sleep.m_value));
			}
			m_bThreadRunning = false;
		}

		void CStats::SLoggingAggregator::UpdateLogging()
		{
			CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

			CryAutoLock<CIGCriticalSection> lock(m_lock);

			int nDirtyCount = 0;
			SLoggingStore* pReversedHead = nullptr;
			SLoggingStore* pReversedTail = nullptr;
			SLoggingStore* pPopped = static_cast<SLoggingStore*>(cigInterlockedPopWholeList(&m_dirtyStack));
			while (pPopped != nullptr)
			{
				SLoggingStore* const pNext = static_cast<SLoggingStore*>(pPopped->pNext);
				pPopped->pNext = pReversedHead;
				if (pReversedTail == nullptr)
				{
					pReversedTail = pPopped;
				}
				pReversedHead = pPopped;
				++nDirtyCount;
				pPopped = pNext;
			}

			if (pReversedHead != nullptr)
			{
				if (m_queue.m_pTail != nullptr)
				{
					CRY_ASSERT(m_queue.m_pTail->pNext == nullptr);
					m_queue.m_pTail->pNext = pReversedHead;
				}
				else
				{
					m_queue.m_pHead = pReversedHead;
				}
				m_queue.m_pTail = pReversedTail;
			}

			const SRMQStatsConfig& rConfig = gEnv->pStartupConfig->GetConfig<SRMQStatsConfig>();
			if (rConfig.logging_enabled.m_value == 0)
			{
				return;
			}

			const CTimeValue now = gEnv->pTimer->GetAsyncTime();
			const float maxBurst = static_cast<float>(rConfig.logging_max_burst.m_value);
			if (m_lastUpdate.GetValue() != 0)
			{
				const float elapsed = static_cast<float>((now - m_lastUpdate).GetSecondsAsDouble());
				m_rateAccumulator = std::min(m_rateAccumulator + elapsed * rConfig.logging_rate.m_value, maxBurst);
			}
			else
			{
				m_rateAccumulator = maxBurst;
			}
			m_lastUpdate = now;

			const int spinLockLoops = rConfig.spin_lock_loops.m_value;
			const int flushPromotion = rConfig.logging_flush_promotion.m_value;
			int nLoggedCount = 0;

			while (m_rateAccumulator >= 1.0f && m_queue.m_pHead != nullptr)
			{
				SLoggingStore* const pStore = m_queue.m_pHead;
				m_queue.m_pHead = static_cast<SLoggingStore*>(pStore->pNext);
				pStore->pNext = nullptr;
				if (m_queue.m_pHead == nullptr)
				{
					m_queue.m_pTail = nullptr;
				}

				const uint32_t priorityAndDecay = pStore->m_writerPriorityAndDecay;
				const ELogPriority prevPriority = pStore->m_loggingPriority;
				pStore->m_loggingPriority = static_cast<ELogPriority>(priorityAndDecay % 3u);

				const uint32_t decayThreshold = GetDecayThreshold(pStore->m_loggingPriority);
				if ((priorityAndDecay / 3u) >= decayThreshold && static_cast<int>(pStore->m_loggingPriority) > 0)
				{
					const uint32_t decayedPriority = static_cast<uint32_t>(static_cast<int>(pStore->m_loggingPriority) - 1);
					if (priorityAndDecay == static_cast<uint32_t>(_InterlockedCompareExchange(
							reinterpret_cast<volatile long*>(&pStore->m_writerPriorityAndDecay),
							static_cast<long>(decayedPriority),
							static_cast<long>(priorityAndDecay))))
					{
						pStore->m_loggingPriority = static_cast<ELogPriority>(decayedPriority);
					}
				}

				if (prevPriority != pStore->m_loggingPriority)
				{
					pStore->m_minNextLogTime =
						pStore->m_lastLogTime + CTimeValue::FromSeconds(static_cast<double>(GetLoggingInterval(pStore->m_loggingPriority)));
				}

				const ELogPriority currentPriority = pStore->m_loggingPriority;
				bool bFlipped = false;
				uint32_t state = 0;

				if (now >= pStore->m_minNextLogTime || (static_cast<int>(prevPriority) < static_cast<int>(currentPriority) && flushPromotion != 0))
				{
					bFlipped = true;
					state = pStore->FlipBufferAndWaitForWriters(spinLockLoops);
				}
				else
				{
					uint32_t expectedState = pStore->m_state;
					while (true)
					{
						const uint32_t observedState = static_cast<uint32_t>(
							_InterlockedCompareExchange(
								reinterpret_cast<volatile long*>(&pStore->m_state),
								static_cast<long>(expectedState & ~kDirtyBit),
								static_cast<long>(expectedState)));
						if (observedState == expectedState)
						{
							state = observedState;
							break;
						}
						expectedState = observedState;
					}
				}

				const uint32_t readIndex = state & kBufferIndexMask;
				if ((state & kDeleteMeBit) != 0)
				{
					pStore->Log(now, readIndex);
					delete pStore;
					++nLoggedCount;
				}
				else if (bFlipped)
				{
					pStore->Log(now, readIndex);
					m_rateAccumulator -= 1.0f;
					++nLoggedCount;
				}
			}

			CIG_PROFILE_APPEND_TAG_INTEGER("Dirty: ", nDirtyCount);
			CIG_PROFILE_APPEND_TAG_INTEGER("Logged: ", nLoggedCount);
		}

		void CStats::SSumAndCountMetric::Init(
			IMetrics* pMetrics,
			Metrics::Domain domain,
			Metrics::Metric metric,
			Metrics::Unit unit,
			std::map<std::string, std::string>&& labels,
			const char* help)
		{
			std::map<std::string, std::string> countLabels(labels);
			m_pCount = pMetrics->CreateCounter(domain, metric, std::move(countLabels), help);
			m_pTotal = pMetrics->CreateCounter(domain, metric, unit, std::move(labels), help);
		}

		void CStats::STimingMetric::Init(
			IMetrics* pMetrics,
			Metrics::Domain domain,
			Metrics::Metric metric,
			Metrics::Unit unit,
			std::map<std::string, std::string>&& labels,
			const char* help)
		{
			std::map<std::string, std::string> countLabels(labels);
			m_pCount = pMetrics->CreateCounter(domain, metric, Metrics::Unit::none, Metrics::Suffix::count, std::move(countLabels), help);
			m_pTotal = pMetrics->CreateCounter(domain, metric, unit, Metrics::Suffix::total, std::move(labels), help);
		}

		CStats::CMetrics& CStats::CMetrics::Get(EHostType remoteHostType)
		{
			const uint32_t index = static_cast<uint32_t>(remoteHostType);
			CRY_ASSERT(index < 4u);
			if (s_instancesByHostType[index] == nullptr)
			{
				CryAutoLock<CIGCriticalSection> lock(m_lock);
				if (s_instancesByHostType[index] == nullptr)
				{
					s_instancesByHostType[index] = std::unique_ptr<CMetrics>(new CMetrics(remoteHostType));
				}
			}
			return *s_instancesByHostType[index];
		}

		CStats::CMetrics::CMetrics(EHostType remoteHostType)
		{
			if (gEnv->pCIGServices == nullptr)
			{
				return;
			}

			IMetrics* const pMetrics = gEnv->pCIGServices->GetMetrics();
			if (pMetrics == nullptr)
			{
				return;
			}

			GetCounter(ECounterStats::SenderBacklogQueueDroppedPackets) = pMetrics->CreateCounter(
				Metrics::Domain::rmq_queue,
				Metrics::Metric::outgoing,
				AddLabels({ { "type", "dropped" } }, remoteHostType),
				"Number of unreliable packets dropped from backlog");
			GetCounter(ECounterStats::SenderAcksReceived) = pMetrics->CreateCounter(
				Metrics::Domain::rmq_ack,
				Metrics::Metric::incoming,
				Metrics::Suffix::total,
				AddLabels({ { "type", "acks" } }, remoteHostType),
				"Number of acks");
			GetCounter(ECounterStats::SenderNAcksReceived) = pMetrics->CreateCounter(
				Metrics::Domain::rmq_ack,
				Metrics::Metric::incoming,
				Metrics::Suffix::total,
				AddLabels({ { "type", "nAcks" } }, remoteHostType),
				"Number of negative acks");
			GetCounter(ECounterStats::SenderPacketsAckedDelivered) = pMetrics->CreateCounter(
				Metrics::Domain::rmq_ack,
				Metrics::Metric::received,
				AddLabels({ { "type", "ack_delivered" } }, remoteHostType),
				"Number of packets acked delivered");
			GetCounter(ECounterStats::SenderPacketsNAckedExpired) = pMetrics->CreateCounter(
				Metrics::Domain::rmq_ack,
				Metrics::Metric::received,
				AddLabels({ { "type", "nack_expired" } }, remoteHostType),
				"Number of packets expired due to negative acks");
			GetCounter(ECounterStats::SenderPacketsLeastUnackedDelivered) = pMetrics->CreateCounter(
				Metrics::Domain::rmq_ack,
				Metrics::Metric::received,
				AddLabels({ { "type", "advance_delivered" } }, remoteHostType),
				"Number of packets acked delivered due to advancing send queue");
			GetCounter(ECounterStats::SenderPacketsLeastUnackedExpired) = pMetrics->CreateCounter(
				Metrics::Domain::rmq_ack,
				Metrics::Metric::received,
				AddLabels({ { "type", "assume_expired" } }, remoteHostType),
				"Number of packets assumed expired due to advancing send queue");
			GetCounter(ECounterStats::ReceiverNewPackets) = pMetrics->CreateCounter(
				Metrics::Domain::rmq_packet,
				Metrics::Metric::received,
				AddLabels({ { "type", "new_packet" } }, remoteHostType),
				"Number of new packets received");
			GetCounter(ECounterStats::ReceiverDuplicatePackets) = pMetrics->CreateCounter(
				Metrics::Domain::rmq_packet,
				Metrics::Metric::received,
				AddLabels({ { "type", "duplicate" } }, remoteHostType),
				"Number of duplicate packets received");
			GetCounter(ECounterStats::ReceiverTooLatePackets) = pMetrics->CreateCounter(
				Metrics::Domain::rmq_packet,
				Metrics::Metric::received,
				AddLabels({ { "type", "too_late" } }, remoteHostType),
				"Number of packets received after later sequences have already been read");
			GetCounter(ECounterStats::ReceiverTooFarAheadPackets) = pMetrics->CreateCounter(
				Metrics::Domain::rmq_packet,
				Metrics::Metric::received,
				AddLabels({ { "type", "too_far_ahead" } }, remoteHostType),
				"Number of too far ahead packets received");
			GetCounter(ECounterStats::ReceiverNoHeaderPackets) = pMetrics->CreateCounter(
				Metrics::Domain::rmq_packet,
				Metrics::Metric::received,
				AddLabels({ { "type", "no_header" } }, remoteHostType),
				"Total number of packets received with missing or incomplete header");
			GetCounter(ECounterStats::ReceiverBadHeaderPackets) = pMetrics->CreateCounter(
				Metrics::Domain::rmq_packet,
				Metrics::Metric::received,
				AddLabels({ { "type", "bad_header" } }, remoteHostType),
				"Total number of packets received with bad sequence linkage");
			GetCounter(ECounterStats::ReceiverGoodputPackets) = pMetrics->CreateCounter(
				Metrics::Domain::rmq_packet,
				Metrics::Metric::incoming,
				AddLabels({ { "type", "goodput" } }, remoteHostType),
				"Number of goodput packets passed to reader");
			GetCounter(ECounterStats::ReceiverResendPackets) = pMetrics->CreateCounter(
				Metrics::Domain::rmq_packet,
				Metrics::Metric::incoming,
				AddLabels({ { "type", "resend" } }, remoteHostType),
				"Number of re-sent packets passed to reader");
			GetCounter(ECounterStats::ReceiverMissingPackets) = pMetrics->CreateCounter(
				Metrics::Domain::rmq_packet,
				Metrics::Metric::incoming,
				AddLabels({ { "type", "missing_packets" } }, remoteHostType),
				"Number of packets missing when passed to reader");
			GetCounter(ECounterStats::ReceiverAcksSent) = pMetrics->CreateCounter(
				Metrics::Domain::rmq_ack,
				Metrics::Metric::sent,
				AddLabels({ { "type", "acks" } }, remoteHostType),
				"Number of acks");
			GetCounter(ECounterStats::ReceiverNAcksSent) = pMetrics->CreateCounter(
				Metrics::Domain::rmq_ack,
				Metrics::Metric::sent,
				AddLabels({ { "type", "nAcks" } }, remoteHostType),
				"Number of negative acks");

			m_gauges[EGaugeStats::SenderBacklogQueuePackets] = pMetrics->CreateGauge(
				Metrics::Domain::rmq_queue,
				Metrics::Metric::outgoing,
				AddLabels({ { "type", "backlog" } }, remoteHostType),
				"Number of packets queued for sending");
			m_gauges[EGaugeStats::SenderBacklogQueueBytes] = pMetrics->CreateGauge(
				Metrics::Domain::rmq_queue,
				Metrics::Metric::outgoing,
				Metrics::Unit::bytes,
				AddLabels({ { "type", "backlog" } }, remoteHostType),
				"Number of bytes queued for sending");
			m_gauges[EGaugeStats::SenderSendQueuePackets] = pMetrics->CreateGauge(
				Metrics::Domain::rmq_queue,
				Metrics::Metric::outgoing,
				AddLabels({ { "type", "inflight" } }, remoteHostType),
				"Number of packets sent awaiting acknowledgement or expiry");
			m_gauges[EGaugeStats::SenderSendQueueBytes] = pMetrics->CreateGauge(
				Metrics::Domain::rmq_queue,
				Metrics::Metric::outgoing,
				Metrics::Unit::bytes,
				AddLabels({ { "type", "inflight" } }, remoteHostType),
				"Number of bytes sent awaiting acknowledgement or expiry");
			m_gauges[EGaugeStats::ReceiverPacketsInQueue] = pMetrics->CreateGauge(
				Metrics::Domain::rmq_queue,
				Metrics::Metric::incoming,
				AddLabels({ { "type", "packets_in_queue" } }, remoteHostType),
				"Number of packets in the receiver queue");

			for (uint32_t msgId = 0; msgId < kNumNetMsgTypes; ++msgId)
			{
				const char* const sMsgName = CNetMsgRouter::GetNetMsgTypeName(&CReplicationViewNetworked::s_netMsgRouter, msgId);
				const uint32_t baseIndex = msgId * kNumMsgSubStats;

				m_sumAndCountPairs[baseIndex + EMsgStats::WriterReserializedMsg].Init(
					pMetrics,
					Metrics::Domain::rmq_msg,
					Metrics::Metric::outgoing,
					Metrics::Unit::bytes,
					AddLabels({ { "msg", sMsgName } }, remoteHostType),
					"Number of message bytes that needed to be reserialized due to bad initial size estimates");
				m_sumAndCountPairs[baseIndex + EMsgStats::WriterUnfragmentedMsg].Init(
					pMetrics,
					Metrics::Domain::rmq_msg,
					Metrics::Metric::sent,
					Metrics::Unit::bytes,
					AddLabels({ { "msg", sMsgName }, { "type", "unfragmented" } }, remoteHostType),
					"Number of unfragmented message bytes");
				m_sumAndCountPairs[baseIndex + EMsgStats::WriterStackFragmentedMsg].Init(
					pMetrics,
					Metrics::Domain::rmq_msg,
					Metrics::Metric::sent,
					Metrics::Unit::bytes,
					AddLabels({ { "msg", sMsgName }, { "type", "stack_fragmented" } }, remoteHostType),
					"Number of message bytes fragmented on stack");
				m_sumAndCountPairs[baseIndex + EMsgStats::WriterHeapFragmentedMsg].Init(
					pMetrics,
					Metrics::Domain::rmq_msg,
					Metrics::Metric::sent,
					Metrics::Unit::bytes,
					AddLabels({ { "msg", sMsgName }, { "type", "heap_fragmented" } }, remoteHostType),
					"Number of message bytes fragmented on heap");
				m_sumAndCountPairs[baseIndex + EMsgStats::ReaderUnfragmentedMsg].Init(
					pMetrics,
					Metrics::Domain::rmq_msg,
					Metrics::Metric::received,
					Metrics::Unit::bytes,
					AddLabels({ { "msg", sMsgName }, { "type", "unfragmented" } }, remoteHostType),
					"Number of unfragmented message bytes");
				m_sumAndCountPairs[baseIndex + EMsgStats::ReaderFragmentedMsg].Init(
					pMetrics,
					Metrics::Domain::rmq_msg,
					Metrics::Metric::received,
					Metrics::Unit::bytes,
					AddLabels({ { "msg", sMsgName }, { "type", "fragmented" } }, remoteHostType),
					"Number of fragmented message bytes");
			}

			m_sumAndCountPairs[ESumAndCountStats::SenderReliablePackets].Init(
				pMetrics,
				Metrics::Domain::rmq_packet,
				Metrics::Metric::sent,
				Metrics::Unit::bytes,
				AddLabels({ { "type", "reliable" } }, remoteHostType),
				"Number of reliable bytes sent");
			m_sumAndCountPairs[ESumAndCountStats::SenderUnreliablePackets].Init(
				pMetrics,
				Metrics::Domain::rmq_packet,
				Metrics::Metric::sent,
				Metrics::Unit::bytes,
				AddLabels({ { "type", "unreliable" } }, remoteHostType),
				"Number of unreliable bytes sent");
			m_sumAndCountPairs[ESumAndCountStats::SenderResentPackets].Init(
				pMetrics,
				Metrics::Domain::rmq_packet,
				Metrics::Metric::sent,
				Metrics::Unit::bytes,
				AddLabels({ { "type", "resends" } }, remoteHostType),
				"Number of resent bytes");
			m_sumAndCountPairs[ESumAndCountStats::ReceiverAckPacketsSent].Init(
				pMetrics,
				Metrics::Domain::rmq_packet,
				Metrics::Metric::sent,
				Metrics::Unit::bytes,
				AddLabels({ { "type", "ack" } }, remoteHostType),
				"Number of ack bytes sent");

			m_timings[ETimingStats::WriterPacketWriteDelay].Init(
				pMetrics,
				Metrics::Domain::rmq_queue,
				Metrics::Metric::outgoing,
				Metrics::Unit::seconds,
				AddLabels({ { "type", "writer" } }, remoteHostType),
				"Packet write delay");
			m_timings[ETimingStats::SenderBacklogQueueDelay].Init(
				pMetrics,
				Metrics::Domain::rmq_queue,
				Metrics::Metric::outgoing,
				Metrics::Unit::seconds,
				AddLabels({ { "type", "backlog" } }, remoteHostType),
				"Packet send delay");
			m_timings[ETimingStats::SenderSendQueueDeliveryDelay].Init(
				pMetrics,
				Metrics::Domain::rmq_queue,
				Metrics::Metric::outgoing,
				Metrics::Unit::seconds,
				AddLabels({ { "type", "inflight" }, { "result", "delivery" } }, remoteHostType),
				"Packet time between send and acknowledgement");
			m_timings[ETimingStats::SenderSendQueueExpiryDelay].Init(
				pMetrics,
				Metrics::Domain::rmq_queue,
				Metrics::Metric::outgoing,
				Metrics::Unit::seconds,
				AddLabels({ { "type", "inflight" }, { "result", "expiry" } }, remoteHostType),
				"Packet time between send and expiry");
			m_timings[ETimingStats::SenderPingDelay].Init(
				pMetrics,
				Metrics::Domain::rmq_ack,
				Metrics::Metric::received,
				Metrics::Unit::seconds,
				AddLabels({ { "type", "ping" } }, remoteHostType),
				"Round Trip Time (Packet time between send and acknowledgement without resends)");
			m_timings[ETimingStats::SenderResendDelay].Init(
				pMetrics,
				Metrics::Domain::rmq_ack,
				Metrics::Metric::received,
				Metrics::Unit::seconds,
				AddLabels({ { "type", "resend" } }, remoteHostType),
				"Resend Delay (Minimum time between send and nack before a packet can be resent or expire)");
			m_timings[ETimingStats::ReceiverDelayRead].Init(
				pMetrics,
				Metrics::Domain::rmq_queue,
				Metrics::Metric::incoming,
				Metrics::Unit::seconds,
				AddLabels({ { "type", "receiver" } }, remoteHostType),
				"Packet receive delay");
			m_timings[ETimingStats::ReceiverTimeSinceLastAckSent].Init(
				pMetrics,
				Metrics::Domain::rmq_packet,
				Metrics::Metric::sent,
				Metrics::Unit::seconds,
				AddLabels({ { "type", "sec_since_last_ack" } }, remoteHostType),
				"Seconds that have lapsed since the last ack");
		}

		CStats::CMetrics::~CMetrics() = default;

		void CStats::CMetrics::Update(const SStatsStore& stats)
		{
			if (m_gauges[0] == nullptr)
			{
				return;
			}

			for (uint32_t i = 0; i < kNumGaugeStats; ++i)
			{
				m_gauges[i]->Increment(static_cast<double>(stats.m_gauges[i]));
			}

			for (uint32_t i = 0; i < kNumCounterStats; ++i)
			{
				m_counters[i]->Increment(static_cast<double>(stats.m_counters[i]));
			}

			for (uint32_t i = 0; i < kNumSumAndCountStats; ++i)
			{
				m_sumAndCountPairs[i].m_pCount->Increment(static_cast<double>(stats.m_sumAndCountPairs[i].m_count));
				m_sumAndCountPairs[i].m_pTotal->Increment(static_cast<double>(stats.m_sumAndCountPairs[i].m_total));
			}

			for (uint32_t i = 0; i < kNumTimingStats; ++i)
			{
				m_timings[i].m_pCount->Increment(static_cast<double>(stats.m_timings[i].m_count));
				const float seconds = static_cast<float>(stats.m_timings[i].m_total.GetSecondsAsDouble());
				m_timings[i].m_pTotal->Increment(static_cast<double>(seconds));
			}
		}

		CStats::CScopedStatsWriter::CScopedStatsWriter(
			CStats* pStats,
			SThreadLocalStore& tlsStore,
			SLoggingStore& loggingStore)
			: m_stats(pStats)
			, m_tlsScope(tlsStore, SThreadLocalStore::s_dirtyLists[static_cast<uint32_t>(pStats->m_connectionInfo->m_remoteHostType)])
			, m_connectionScope(loggingStore, s_loggingAggregator.m_dirtyStack)
		{
		}

		CStats::CScopedStatsWriter::~CScopedStatsWriter()
		{
			m_tlsScope.m_addToDirty = true;
			SLoggingStore* const pLogging = m_stats->m_perConnection.m_pLogging;
			if (pLogging != nullptr && pLogging->m_minNextLogTime <= gEnv->pTimer->GetAsyncTime())
			{
				m_connectionScope.m_addToDirty = true;
			}
		}

		CStats::CStats(const SConnectionInfo& connectionInfo)
			: m_perConnection{ new SLoggingStore(connectionInfo) }
			, m_connectionInfo(&connectionInfo)
			, m_gaugeValues{}
		{
		}

		CStats::~CStats()
		{
			SThreadLocalStore& rTlsStore = SThreadLocalStore::Get(m_connectionInfo->m_remoteHostType);

			uint32_t acquiredIndex = 0;
			uint32_t expectedState = rTlsStore.m_state;
			while (true)
			{
				acquiredIndex = expectedState & kBufferIndexMask;
				const int32_t step = (acquiredIndex != 0) ? kWriterCountStep1 : kWriterCountStep0;
				const uint32_t observedState = static_cast<uint32_t>(
					_InterlockedCompareExchange(
						reinterpret_cast<volatile long*>(&rTlsStore.m_state),
						static_cast<long>(expectedState + step),
						static_cast<long>(expectedState)));
				if (observedState == expectedState)
				{
					break;
				}
				expectedState = observedState;
			}

			for (uint32_t i = 0; i < kNumGaugeStats; ++i)
			{
				rTlsStore.m_stats[acquiredIndex].m_gauges[i] -= m_gaugeValues[i];
			}

			const int32_t releaseStep = (acquiredIndex != 0) ? kWriterCountStep1 : kWriterCountStep0;
			const uint32_t releasedState = static_cast<uint32_t>(
				_InterlockedExchangeAdd(reinterpret_cast<volatile long*>(&rTlsStore.m_state), -releaseStep)) - static_cast<uint32_t>(releaseStep);
			const uint32_t shift = (acquiredIndex != 0) ? kWriterCountShift1 : kWriterCountShift0;

			if (((releasedState >> shift) & kWriterCountBitMask) == 0 && (releasedState & kBufferIndexMask) != acquiredIndex)
			{
				g_cigWakeByAddressSingleFunc(&rTlsStore.m_state);
			}

			SLoggingStore* const pLogging = m_perConnection.m_pLogging;
			if (pLogging != nullptr)
			{
				const uint32_t prevState = static_cast<uint32_t>(
					_InterlockedOr(reinterpret_cast<volatile long*>(&pLogging->m_state), static_cast<long>(kDirtyBit | kDeleteMeBit)));
				if ((prevState & kDirtyBit) == 0)
				{
					cigInterlockedPushEntry(s_loggingAggregator.m_dirtyStack, *pLogging);
				}
			}
		}

		CStats::CScopedStatsWriter CStats::StatsWriterScope()
		{
			SThreadLocalStore& rTlsStore = SThreadLocalStore::Get(m_connectionInfo->m_remoteHostType);
			return CScopedStatsWriter(this, rTlsStore, *m_perConnection.m_pLogging);
		}
	}
}
