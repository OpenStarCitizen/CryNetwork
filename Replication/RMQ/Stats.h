#pragma once

#include <cstdint>
#include <map>
#include <memory>
#include <string>
#include <EASTL/vector.h>

#include "CryCore/StartupConfig/StartupConfig.h"
#include "CryNetwork/INetwork.h"
#include "CryString/CryString.h"
#include "CrySystem/TimeValue.h"
#include "Metrics/IMetrics.h"
#include "Multithreading/CigCriticalSection.h"
#include "Multithreading/CigInterlockedLinkedList.h"
#include "Replication/RMQ/CommonDefs.h"

struct SRMQStatsConfig : public StartupConfig::IConfig
{
private:
	friend struct StartupConfig::SAutoRegisterConfig<SRMQStatsConfig>;

	explicit SRMQStatsConfig(StartupConfig::IConfigManager* pManager);

public:
	StartupConfig::SValue<int> spin_lock_loops;
	StartupConfig::SValue<int> logging_enabled;
	StartupConfig::SValue<int> logging_max_burst;
	StartupConfig::SValue<float> logging_rate;
	StartupConfig::SValue<int> logging_flush_promotion;
	StartupConfig::SValue<int> logging_initial_priority;
	StartupConfig::SValue<float> logging_interval_info;
	StartupConfig::SValue<float> logging_interval_notice;
	StartupConfig::SValue<float> logging_interval_warning;
	StartupConfig::SValue<int> logging_decay_notice;
	StartupConfig::SValue<int> logging_decay_warning;
	StartupConfig::SValue<int> logging_thread;
	StartupConfig::SValue<int> logging_sleep;
};

namespace cig
{
	namespace rmq
	{
		class CStats
		{
		public:
			struct SSumAndCountStat
			{
				uint64_t m_count = 0;
				uint64_t m_total = 0;
			};

			struct STimingStat
			{
				uint64_t m_count = 0;
				CTimeValue m_total;
			};

			struct alignas(64) SStatsStore
			{
				void Accumulate(const SStatsStore& other);

				int64_t m_gauges[EGaugeStats::ReceiverPacketsInQueue + 1]{};
				uint64_t m_counters[ECounterStats::ReceiverNAcksSent + 1]{};
				SSumAndCountStat m_sumAndCountPairs[ESumAndCountStats::ReceiverAckPacketsSent + 1]{};
				STimingStat m_timings[ETimingStats::END]{};
			};

			struct alignas(64) SStatsData : public SInterlockedLinkedListEntry
			{
				SStatsData();
				uint32_t FlipBufferAndWaitForWriters(int spinLockLoops);

				uint32_t m_state = 0;
				alignas(64) SStatsStore m_stats[2];
			};

			struct SThreadLocalStore : public SStatsData
			{
				struct STlsSlot
				{
					SThreadLocalStore* m_pStore = nullptr;
					SInterlockedLinkedListHeader* m_pDeleteMeDirtyList = nullptr;
				};

				struct STlsSlotsByHostType
				{
					~STlsSlotsByHostType();
					STlsSlot m_slots[4]{};
				};

				static SThreadLocalStore& Get(EHostType hostType);
				static void UpdateMetrics();

				uint32_t m_debugThreadId = 0;
				CryStringT<char> m_debugThreadName;
				uint32_t m_debugIndex = 0;

				static SInterlockedLinkedListHeader s_dirtyLists[4];
				static eastl::vector<SThreadLocalStore*> s_debugInstances;
				static thread_local STlsSlotsByHostType tls_instancesByHostType;
			};

			struct CScopedWriter
			{
				CScopedWriter(SStatsData& data, SInterlockedLinkedListHeader& dirtyListHead);
				~CScopedWriter();

				CScopedWriter(const CScopedWriter&) = delete;
				CScopedWriter& operator=(const CScopedWriter&) = delete;

				SStatsStore* m_pStats = nullptr;
				SStatsData* m_data = nullptr;
				SInterlockedLinkedListHeader* m_dirtyListHead = nullptr;
				uint32_t m_index = 0;
				bool m_addToDirty = false;
			};

			struct SLoggingStore : public SStatsData
			{
				explicit SLoggingStore(const SConnectionInfo& connectionInfo);
				void Log(CTimeValue now, uint32_t readIndex);

				CTimeValue m_lastLogTime;
				CTimeValue m_minNextLogTime;
				uint32_t m_writerPriorityAndDecay = 0;
				ELogPriority m_loggingPriority = static_cast<ELogPriority>(0);
				uint32_t m_logIndex = 0;
				SConnectionInfo m_connectionInfo;
				int64_t m_accumulatedGauges[EGaugeStats::ReceiverPacketsInQueue + 1]{};
			};

			struct SLoggingAggregator
			{
				struct SLinkedList
				{
					SLoggingStore* m_pHead = nullptr;
					SLoggingStore* m_pTail = nullptr;
				};

				void ThreadLoop();
				void UpdateLogging();

				SInterlockedLinkedListHeader m_dirtyStack{};
				SLinkedList m_queue;
				CTimeValue m_lastUpdate;
				float m_rateAccumulator = 0.0f;
				bool m_bThreadRunning = false;
				CIGCriticalSection m_lock;
			};

			struct SSumAndCountMetric
			{
				SSumAndCountMetric() = default;
				void Init(
					IMetrics* pMetrics,
					Metrics::Domain domain,
					Metrics::Metric metric,
					Metrics::Unit unit,
					std::map<std::string, std::string>&& labels,
					const char* help);

				std::shared_ptr<Metrics::IVariableMetric<Metrics::ICounter>> m_pCount;
				std::shared_ptr<Metrics::IVariableMetric<Metrics::ICounter>> m_pTotal;
			};

			struct STimingMetric
			{
				STimingMetric() = default;
				void Init(
					IMetrics* pMetrics,
					Metrics::Domain domain,
					Metrics::Metric metric,
					Metrics::Unit unit,
					std::map<std::string, std::string>&& labels,
					const char* help);

				std::shared_ptr<Metrics::IVariableMetric<Metrics::ICounter>> m_pCount;
				std::shared_ptr<Metrics::IVariableMetric<Metrics::ICounter>> m_pTotal;
			};

			class CMetrics
			{
			public:
				static CMetrics& Get(EHostType remoteHostType);

				explicit CMetrics(EHostType remoteHostType);
				~CMetrics();

				std::shared_ptr<Metrics::IVariableMetric<Metrics::ICounter>>& GetCounter(ECounterStats stat)
				{
					return m_counters[stat];
				}

				void Update(const SStatsStore& stats);

			private:
				friend struct SThreadLocalStore;

				std::shared_ptr<Metrics::IVariableMetric<Metrics::IGauge>> m_gauges[EGaugeStats::ReceiverPacketsInQueue + 1];
				std::shared_ptr<Metrics::IVariableMetric<Metrics::ICounter>> m_counters[ECounterStats::ReceiverNAcksSent + 1];
				SSumAndCountMetric m_sumAndCountPairs[ESumAndCountStats::ReceiverAckPacketsSent + 1];
				STimingMetric m_timings[ETimingStats::END];

				static CIGCriticalSection m_lock;
				static std::unique_ptr<CMetrics> s_instancesByHostType[4];
			};

			struct SPerConnectionLogging
			{
				SLoggingStore* m_pLogging = nullptr;
			};

			struct CScopedStatsWriter
			{
				CScopedStatsWriter(CStats* pStats, SThreadLocalStore& tlsStore, SLoggingStore& loggingStore);
				~CScopedStatsWriter();

				CScopedStatsWriter(const CScopedStatsWriter&) = delete;
				CScopedStatsWriter& operator=(const CScopedStatsWriter&) = delete;

				CStats* m_stats = nullptr;
				CScopedWriter m_tlsScope;
				CScopedWriter m_connectionScope;
			};

			explicit CStats(const SConnectionInfo& connectionInfo);
			~CStats();

			CScopedStatsWriter StatsWriterScope();

			SPerConnectionLogging m_perConnection;
			const SConnectionInfo* m_connectionInfo = nullptr;
			int64_t m_gaugeValues[EGaugeStats::ReceiverPacketsInQueue + 1]{};

			static SLoggingAggregator s_loggingAggregator;
		};
	}
}
