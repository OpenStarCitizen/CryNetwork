#pragma once

#include <cstdint>

#include <CryCore/SmartPtr.h>
#include <CrySystem/Profiling/CigProfile.h>
#include <CrySystem/TimeValue.h>

class CReplicationModel;
enum class EContextViewState : uint8_t;

class CCET_CreateModelViews : public IContextEstablishTask
{
public:
	explicit CCET_CreateModelViews(CReplicationModel* pModel)
		: m_pModel(pModel)
	{
		CRY_ASSERT(m_pModel != nullptr);
	}
	virtual ~CCET_CreateModelViews() override = default;

	virtual CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime) override;
	virtual const char* GetName() const override;
	virtual EProfiledSubsystem GetSubsystem() const override;

private:
	CReplicationModel* m_pModel;
};

class CCET_ModelWaitForViews : public IContextEstablishTask
{
public:
	explicit CCET_ModelWaitForViews(CReplicationModel* pModel)
		: m_pModel(pModel)
	{
		CRY_ASSERT(m_pModel != nullptr);
	}
	virtual ~CCET_ModelWaitForViews() override = default;

	virtual CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime) override;
	virtual const char* GetName() const override;
	virtual EProfiledSubsystem GetSubsystem() const override;

private:
	CReplicationModel* m_pModel;
};

class CCET_InitEntityClassRegistry : public IContextEstablishTask
{
public:
	CCET_InitEntityClassRegistry() = default;
	virtual ~CCET_InitEntityClassRegistry() override = default;

	virtual CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime) override;
	virtual const char* GetName() const override;
	virtual EProfiledSubsystem GetSubsystem() const override;
};

class CCET_CacheSolarSystemStreamingGroupRoots : public IContextEstablishTask
{
public:
	CCET_CacheSolarSystemStreamingGroupRoots(CReplicationModel* pModel, bool bExcludeServerOnly)
		: m_pModel(pModel)
		, m_bExcludeServerOnly(bExcludeServerOnly)
	{
		CRY_ASSERT(m_pModel != nullptr);
	}
	virtual ~CCET_CacheSolarSystemStreamingGroupRoots() override = default;

	virtual CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime) override;
	virtual const char* GetName() const override;
	virtual EProfiledSubsystem GetSubsystem() const override;

private:
	CReplicationModel* m_pModel;
	bool m_bExcludeServerOnly;
};

class CCET_ConnectToMesh : public IContextEstablishTask
{
public:
	explicit CCET_ConnectToMesh(CReplicationModel* pModel)
		: m_pModel(pModel)
	{
		CRY_ASSERT(m_pModel != nullptr);
	}
	virtual ~CCET_ConnectToMesh() override = default;

	virtual CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime) override;
	virtual const char* GetName() const override;
	virtual EProfiledSubsystem GetSubsystem() const override;

private:
	CReplicationModel* m_pModel;
};

class CCET_SetupTerritories : public IContextEstablishTask
{
public:
	explicit CCET_SetupTerritories(CReplicationModel* pModel)
		: m_pModel(pModel)
		, m_setupStarted(false)
	{
		CRY_ASSERT(m_pModel != nullptr);
	}
	virtual ~CCET_SetupTerritories() override = default;

	virtual CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime) override;
	virtual const char* GetName() const override;
	virtual EProfiledSubsystem GetSubsystem() const override;

private:
	CReplicationModel* m_pModel;
	bool m_setupStarted;
};

class CCET_ShardLoaded : public IContextEstablishTask
{
public:
	explicit CCET_ShardLoaded(CReplicationModel* pModel)
		: m_pModel(pModel)
	{
		CRY_ASSERT(m_pModel != nullptr);
	}
	virtual ~CCET_ShardLoaded() override = default;

	virtual CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime) override;
	virtual const char* GetName() const override;
	virtual EProfiledSubsystem GetSubsystem() const override;

private:
	CReplicationModel* m_pModel;
};

class CCET_SetSupervisorStatus : public IContextEstablishTask
{
public:
	explicit CCET_SetSupervisorStatus(EContextViewState state)
		: m_state(state)
	{
	}
	virtual ~CCET_SetSupervisorStatus() override = default;

	virtual CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime) override;
	virtual const char* GetName() const override;
	virtual EProfiledSubsystem GetSubsystem() const override;

private:
	EContextViewState m_state;
};

class CCET_WaitForSolarSystem : public IContextEstablishTask
{
public:
	explicit CCET_WaitForSolarSystem(CReplicationModel* pModel)
		: m_pModel(pModel)
	{
		CRY_ASSERT(m_pModel != nullptr);
	}
	virtual ~CCET_WaitForSolarSystem() override = default;

	virtual CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime) override;
	virtual const char* GetName() const override;
	virtual EProfiledSubsystem GetSubsystem() const override;

private:
	CReplicationModel* m_pModel;
};
