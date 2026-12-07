#include "StdAfx.h"
#include "CET_Editor.h"

#include "Network.h"
#include "Replication/Services/EditorService.h"

const char* CCET_PullEditTimeBinds::GetName() const
{
	return "PullEditTimeBinds";
}

EProfiledSubsystem CCET_PullEditTimeBinds::GetSubsystem() const
{
	return static_cast<EProfiledSubsystem>(55);
}

CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> CCET_PullEditTimeBinds::Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime)
{
	CNetwork::Get()->GetEditorService()->PullEditTimeBinds();
	return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Finished);
}
