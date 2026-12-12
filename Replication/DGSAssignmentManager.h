#pragma once

#include <memory>
#include <CigBitSet.h>
#include <CigPODWeakPtr.h>
#include <StartupConfig/CigStartupConfig.h>

class CDGSManager;
class CReplicatedEntity;
class CReplicationModel;
class CTerritoryManager;
struct IReplicationView;

struct CDGSAssignmentManagerConfig : public StartupConfig::IConfig
{
private:
	friend struct StartupConfig::SAutoRegisterConfig<CDGSAssignmentManagerConfig>;
	friend class ICigStartupConfig;

	explicit CDGSAssignmentManagerConfig(StartupConfig::IConfigManager* pManager);

public:
	StartupConfig::SValue<int> track_dgs_assignments;
	StartupConfig::SValue<float> streaming_group_load_cost_biasing;
};

class CDGSAssignmentManager
{
public:
	CDGSAssignmentManager(CReplicationModel& model, CDGSManager& dgsManager, CTerritoryManager* pTerritoryManager)
		: m_config(&gEnv->pStartupConfig->GetConfig<CDGSAssignmentManagerConfig>())
		, m_dgsManager(&dgsManager)
		, m_model(&model)
		, m_pTerritoryManager(pTerritoryManager)
	{
	}

	std::weak_ptr<IReplicationView> GetBestAuthorityOnFullyStreamedIn(CigPODWeakPtr<const CReplicatedEntity> pRepEnt, std::shared_ptr<IReplicationView> pRequestingView);
	std::weak_ptr<IReplicationView> GetBestAuthorityOnParentChange(CigPODWeakPtr<const CReplicatedEntity> pRepEnt) const;
	void ProcessStarHashResult(const CCigBitSet<1024>& serverConnectionsBitSet, CigPODWeakPtr<const CReplicatedEntity> pRepEnt, CCigBitSet<1024>& desiredViewsBitSet);
	std::weak_ptr<IReplicationView> GetBestAuthorityOnQueuedAuthorityChange(CigPODWeakPtr<const CReplicatedEntity> pRepEnt);

	CTerritoryManager* GetTerritoryManager() const
	{
		return m_pTerritoryManager;
	}

private:
	friend class CReplicationModel;

	const CDGSAssignmentManagerConfig* m_config;
	CDGSManager* m_dgsManager;
	CReplicationModel* m_model;
	CTerritoryManager* m_pTerritoryManager;
};
