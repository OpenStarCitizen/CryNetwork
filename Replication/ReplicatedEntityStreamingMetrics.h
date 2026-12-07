#pragma once

#include <cstdint>
#include <memory>

#include "CigPODWeakPtr.h"
#include "CigTemporaryFunction.h"
#include "CryNetwork/INetwork.h"
#include "Metrics/EntityStreamingMetrics.h"
#include "Metrics/IMetrics.h"
#include "Replication/ReplicatedEntity.h"

struct SServiceConfigMetrics;

class CReplicatedEntityStreamingMetrics
{
public:
	struct SClassMetrics
	{
		std::shared_ptr<Metrics::IVariableMetric<Metrics::IGauge>> pEntityCountEntityGraph[5];
		std::shared_ptr<Metrics::IVariableMetric<Metrics::IGauge>> pEntityCountReplicatedServer[5];
		std::shared_ptr<Metrics::IVariableMetric<Metrics::IGauge>> pEntityCountReplicatedClient[5];
	};

	static CReplicatedEntityStreamingMetrics& Get()
	{
		if (m_sInstance == nullptr)
		{
			m_sInstance = new CReplicatedEntityStreamingMetrics();
		}
		return *m_sInstance;
	}

	void OnReplicatedEntityCreated(CigPODWeakPtr<const CReplicatedEntity> pRepEntity, EHostType localHostType)
	{
		if (m_config->module_entity_stats.m_value == 0 || localHostType != EHostType::Replicant)
		{
			return;
		}

		const Metrics::EEntityStreamingCategory category = Metrics::GetEntityStreamingCategory(pRepEntity->GetFlags());
		ForEachCategory(pRepEntity, [this, category](int index)
		{
			m_perTypeMetrics[index].pEntityCountEntityGraph[static_cast<size_t>(category)]->Increment();
		});
	}

	void OnReplicatedEntityDestroyed(CigPODWeakPtr<const CReplicatedEntity> pRepEntity, EHostType localHostType)
	{
		if (m_config->module_entity_stats.m_value == 0 || localHostType != EHostType::Replicant)
		{
			return;
		}

		const Metrics::EEntityStreamingCategory category = Metrics::GetEntityStreamingCategory(pRepEntity->GetFlags());
		ForEachCategory(pRepEntity, [this, category](int index)
		{
			m_perTypeMetrics[index].pEntityCountEntityGraph[static_cast<size_t>(category)]->Decrement();
		});
	}

	void OnReplicatedEntityBind(CigPODWeakPtr<const CReplicatedEntity> pRepEntity, EHostType remoteHostType);
	void OnReplicatedEntityUnbind(CigPODWeakPtr<const CReplicatedEntity> pRepEntity, EHostType remoteHostType);

	static int GetClassCategoryFlags(CReplicatedEntity* pRepEntity);

private:
	CReplicatedEntityStreamingMetrics();

	void ForEachCategory(CigPODWeakPtr<const CReplicatedEntity> pRepEntity, CigTemporaryFunction<void(int)> callback)
	{
		callback(12);
		uint32_t bit = 1;
		for (int i = 0; i < 13; ++i)
		{
			if ((pRepEntity->GetMetricsClassCategoryFlags() & bit) != 0)
			{
				callback(i);
			}
			bit = (bit << 1) | (bit >> 31);
		}
	}

	static CReplicatedEntityStreamingMetrics* m_sInstance;

	SClassMetrics m_perTypeMetrics[13];
	const SServiceConfigMetrics* m_config;
};
