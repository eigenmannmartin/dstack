import React from 'react';
import { useTranslation } from 'react-i18next';
import { format } from 'date-fns';

import { NavigateLink, StatusIndicator } from 'components';

import { DATE_TIME_FORMAT } from 'consts';
import { getRunStatus, getRunStatusMessage, getStatusIconColor, getStatusIconType } from 'libs/run';
import { ROUTES } from 'routes';

import { formatRelativeTime, formatRetryPolicy, formatWaitingDuration, getQueuedRunName } from '../helpers';

export const useColumnsDefinitions = ({ now }: { now: number }) => {
    const { t } = useTranslation();

    const columns = [
        {
            id: 'position',
            header: t('runs.queue.position'),
            cell: (item: IQueuedRun) => item.position,
        },
        {
            id: 'run_name',
            header: t('projects.run.run_name'),
            cell: (item: IQueuedRun) => (
                <NavigateLink href={ROUTES.PROJECT.DETAILS.RUNS.DETAILS.FORMAT(item.run.project_name, item.run.id)}>
                    {getQueuedRunName(item)}
                </NavigateLink>
            ),
        },
        {
            id: 'user',
            header: t('projects.run.hub_user_name'),
            cell: (item: IQueuedRun) => (
                <NavigateLink href={ROUTES.USER.DETAILS.FORMAT(item.run.user)}>{item.run.user}</NavigateLink>
            ),
        },
        {
            id: 'priority',
            header: t('projects.run.priority'),
            cell: (item: IQueuedRun) => item.priority,
        },
        {
            id: 'status',
            header: t('projects.run.status'),
            cell: (item: IQueuedRun) => {
                const { status, terminationReason } = getRunStatus(item.run);
                const statusMessage = getRunStatusMessage(item.run);

                return (
                    <StatusIndicator
                        type={getStatusIconType(status, terminationReason)}
                        colorOverride={getStatusIconColor(status, terminationReason, statusMessage)}
                    >
                        {statusMessage}
                    </StatusIndicator>
                );
            },
        },
        {
            id: 'waiting',
            header: t('runs.queue.waiting'),
            cell: (item: IQueuedRun) => formatWaitingDuration(item.waiting_since, now),
        },
        {
            id: 'submitted_at',
            header: t('projects.run.submitted_at'),
            cell: (item: IQueuedRun) => format(new Date(item.run.submitted_at), DATE_TIME_FORMAT),
        },
        {
            id: 'retry',
            header: t('runs.queue.retry'),
            cell: (item: IQueuedRun) => formatRetryPolicy(item.retry) ?? t('runs.queue.no_retry'),
        },
        {
            id: 'resubmission_attempt',
            header: t('runs.queue.resubmission_attempt'),
            cell: (item: IQueuedRun) => item.retry?.resubmission_attempt || '-',
        },
        {
            id: 'next_resubmission_at',
            header: t('runs.queue.next_resubmission_at'),
            cell: (item: IQueuedRun) => formatRelativeTime(item.retry?.next_resubmission_at, now) ?? '-',
        },
        {
            id: 'deadline',
            header: t('runs.queue.deadline'),
            cell: (item: IQueuedRun) => formatRelativeTime(item.retry?.deadline, now) ?? '-',
        },
        {
            id: 'wait_reason',
            header: t('runs.queue.wait_reason'),
            cell: (item: IQueuedRun) => item.wait_reason ?? '-',
        },
    ];

    return { columns } as const;
};
