#pragma once

#include <cstddef>
#include <CryNetwork/IShardSupervisorService.h>
#include <CryNetwork/IShardSupervisorServiceListener.h>

static_assert(sizeof(IShardSupervisorService) == 8);
static_assert(sizeof(IShardSupervisorServiceListener) == 72);
static_assert(sizeof(SUnitRequest) == 16);
static_assert(alignof(SUnitRequest) == 8);
static_assert(offsetof(SUnitRequest, numUnits) == 0);
static_assert(offsetof(SUnitRequest, scalingLabel) == 8);
