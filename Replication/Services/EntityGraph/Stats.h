#pragma once

#include <cstdint>
#include <memory>
#include <CrySystem/TimeValue.h>
#include <CryThreading/CigCriticalSection.h>
#include <EASTL/vector.h>

struct SServiceConfigMetrics;

namespace Metrics
{
	struct ICounter;
	struct IHistogram;

	template <typename TMetricType>
	struct IVariableMetric;
}

namespace cig
{
	namespace eg
	{
		enum EQueryType : uint8_t
		{
			EUniverseQuery = 0x0,
			EUnstreamableQuery = 0x1,
			EZoneQuery = 0x2,
			EUnstowQuery = 0x3,
			ECreationQuery = 0x4,
		};

		using TQueryType = uint8_t;

		class CStats
		{
		public:
			struct SQuery
			{
				SQuery();
				~SQuery() = default;

				bool m_doneInit = false;
				eastl::vector<std::shared_ptr<Metrics::IVariableMetric<Metrics::ICounter>>> m_pQueryCounter;
				eastl::vector<std::shared_ptr<Metrics::IVariableMetric<Metrics::ICounter>>> m_pQueryResponseCounter;
				eastl::vector<std::shared_ptr<Metrics::IVariableMetric<Metrics::ICounter>>> m_pQueryResponseNodeCount;
				eastl::vector<std::shared_ptr<Metrics::IVariableMetric<Metrics::ICounter>>> m_pQueryCompleteCounter;
				eastl::vector<std::shared_ptr<Metrics::IVariableMetric<Metrics::ICounter>>> m_pQueryCompleteNodeCount;
				eastl::vector<std::shared_ptr<Metrics::IVariableMetric<Metrics::ICounter>>> m_pQueryCompletePartCount;
				eastl::vector<std::shared_ptr<Metrics::IVariableMetric<Metrics::ICounter>>> m_pQueryProcessingNodeCount;
				eastl::vector<std::shared_ptr<Metrics::IVariableMetric<Metrics::ICounter>>> m_pQueryProcessingSnapshotCount;
				eastl::vector<std::shared_ptr<Metrics::IVariableMetric<Metrics::ICounter>>> m_pQueryProcessingEdgeCount;
				std::shared_ptr<Metrics::IVariableMetric<Metrics::IHistogram>> m_pQueryResultDelay;
				std::shared_ptr<Metrics::IVariableMetric<Metrics::IHistogram>> m_pQueryResponseDelay;
				std::shared_ptr<Metrics::IVariableMetric<Metrics::IHistogram>> m_pQueryCompleteDelay;
				std::shared_ptr<Metrics::IVariableMetric<Metrics::IHistogram>> m_pQueryProcessingDelay;
				std::shared_ptr<Metrics::IVariableMetric<Metrics::IHistogram>> m_pQuerySnapshotProcessingDelay;
				std::shared_ptr<Metrics::IVariableMetric<Metrics::IHistogram>> m_pQueryNodeProcessingDelay;
				std::shared_ptr<Metrics::IVariableMetric<Metrics::IHistogram>> m_pQueryEdgeProcessingDelay;
			};

			CStats();

			void OnQuerySend(EQueryType type);
			void OnQueryResponse(EQueryType type, uint32_t partNodeCount, CTimeValue timeSinceLastPart);
			void OnQueryComplete(EQueryType type, uint32_t nodeCount, uint32_t parts, CTimeValue inflightTime);
			void OnQueryProcessingComplete(
				EQueryType type,
				uint32_t nodeCount,
				uint32_t snapshotCount,
				uint32_t edgeCount,
				CTimeValue snapshotProcessingTime,
				CTimeValue nodeProcessingTime,
				CTimeValue edgeProcessingTime,
				CTimeValue processingTime);
			void OnQueryResult(CTimeValue timeSinceFirstRequest);

		private:
			static CIGCriticalSection m_lock;

			SQuery m_query;
			const SServiceConfigMetrics* m_config = nullptr;
		};
	}
}
