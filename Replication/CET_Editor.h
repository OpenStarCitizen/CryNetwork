#pragma once

#include <CryCore/SmartPtr.h>
#include <CrySystem/Profiling/CigProfile.h>
#include <CrySystem/TimeValue.h>

class CCET_PullEditTimeBinds : public IContextEstablishTask
{
public:
	virtual ~CCET_PullEditTimeBinds() override = default;

	virtual CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime) override;
	virtual const char* GetName() const override;
	virtual EProfiledSubsystem GetSubsystem() const override;
};
