import { useTranslation } from 'react-i18next';

import { useColumnsDefinitions as useRunColumnsDefinitions } from '../../List/hooks';
import { formatRunRetryPolicy } from '../helpers';

const RUN_COLUMN_IDS = ['run_name', 'hub_user_name', 'priority', 'submitted_at', 'status'];

export const useColumnsDefinitions = () => {
    const { t } = useTranslation();
    const { columns: runColumns } = useRunColumnsDefinitions();

    const columns = [
        {
            id: 'position',
            header: t('runs.queue.position'),
            cell: (item: IQueuedRun) => item.position,
        },
        ...RUN_COLUMN_IDS.flatMap((id) => runColumns.filter((column) => column.id === id)).map((column) => ({
            ...column,
            cell: (item: IQueuedRun) => column.cell(item.run),
        })),
        {
            id: 'retry',
            header: t('runs.queue.retry'),
            cell: (item: IQueuedRun) => formatRunRetryPolicy(item.run) ?? t('runs.queue.no_retry'),
        },
        {
            id: 'wait_reason',
            header: t('runs.queue.wait_reason'),
            cell: (item: IQueuedRun) => item.wait_reason ?? '-',
        },
    ];

    return { columns } as const;
};
