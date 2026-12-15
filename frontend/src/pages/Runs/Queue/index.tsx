import React, { useEffect } from 'react';
import { useTranslation } from 'react-i18next';
import { formatDuration, intervalToDuration } from 'date-fns';

import { Button, Header, ListEmptyMessage, SelectCSD, Table } from 'components';

import { useBreadcrumbs } from 'hooks';
import { useProjectFilter } from 'hooks/useProjectFilter';
import { ROUTES } from 'routes';
import { useGetQueueQuery } from 'services/run';

import { useColumnsDefinitions } from '../List/hooks';

import styles from './styles.module.scss';

const RUN_COLUMN_IDS = ['run_name', 'hub_user_name', 'priority', 'submitted_at', 'status'];

export const RunQueue: React.FC = () => {
    const { t } = useTranslation();
    const { columns: runColumns } = useColumnsDefinitions();
    const { projectOptions, selectedProject, setSelectedProject } = useProjectFilter({ localStorePrefix: 'runs-queue' });
    const projectName = selectedProject?.value ?? '';

    useBreadcrumbs([
        { text: t('projects.runs'), href: ROUTES.RUNS.LIST },
        { text: t('runs.queue.title'), href: ROUTES.RUNS.QUEUE },
    ]);

    useEffect(() => {
        if (!selectedProject && projectOptions.length) {
            setSelectedProject(projectOptions[0]);
        }
    }, [selectedProject, projectOptions]);

    // `currentData` is cleared when the project changes, unlike `data`, which keeps the previous project's queue.
    const { currentData, isFetching, refetch } = useGetQueueQuery(
        { project_name: projectName },
        { skip: !projectName, pollingInterval: 10000 },
    );

    const columns = [
        { id: 'position', header: '#', cell: (item: IQueuedRun) => item.position },
        ...RUN_COLUMN_IDS.flatMap((id) => runColumns.filter((column) => column.id === id)).map((column) => ({
            ...column,
            cell: (item: IQueuedRun) => column.cell(item.run),
        })),
        {
            id: 'retry',
            header: t('runs.queue.retry'),
            cell: ({ run }: IQueuedRun) => {
                const retry = run.jobs[0]?.job_spec.retry;
                const duration = retry && formatDuration(intervalToDuration({ start: 0, end: retry.duration * 1000 }));
                return retry ? `${retry.on_events.join(', ')} for ${duration}` : '-';
            },
        },
        { id: 'wait_reason', header: t('runs.queue.wait_reason'), cell: (item: IQueuedRun) => item.wait_reason ?? '-' },
    ];

    return (
        <Table
            variant="full-page"
            columnDefinitions={columns}
            items={currentData ?? []}
            loading={!currentData && isFetching}
            loadingText={t('common.loading')}
            stickyHeader={true}
            empty={
                <ListEmptyMessage title={t('runs.queue.empty_message_title')} message={t('runs.queue.empty_message_text')} />
            }
            header={
                <Header
                    variant="awsui-h1-sticky"
                    description={t('runs.queue.description')}
                    actions={
                        <Button
                            iconName="refresh"
                            disabled={!projectName || isFetching}
                            ariaLabel={t('common.refresh')}
                            onClick={refetch}
                        />
                    }
                >
                    {t('runs.queue.title')}
                </Header>
            }
            filter={
                <div className={styles.projectSelect}>
                    <SelectCSD
                        selectedOption={selectedProject}
                        options={projectOptions}
                        onChange={({ detail }) => setSelectedProject(detail.selectedOption)}
                        placeholder={t('runs.queue.select_project')}
                        filteringType="auto"
                    />
                </div>
            }
        />
    );
};
