import React, { useEffect } from 'react';
import { useTranslation } from 'react-i18next';

import { Box, Button, Header, SelectCSD, SpaceBetween, Table } from 'components';

import { useBreadcrumbs, useCollection } from 'hooks';
import { useProjectFilter } from 'hooks/useProjectFilter';
import { ROUTES } from 'routes';
import { useGetQueueQuery } from 'services/run';

import { useStopRuns } from '../List/hooks';
import { useColumnsDefinitions } from './hooks';

import styles from './styles.module.scss';

const QUEUE_POLLING_INTERVAL_MS = 10000;

export const RunQueue: React.FC = () => {
    const { t } = useTranslation();

    useBreadcrumbs([
        { text: t('projects.runs'), href: ROUTES.RUNS.LIST },
        { text: t('runs.queue.title'), href: ROUTES.RUNS.QUEUE },
    ]);

    const { projectOptions, selectedProject, setSelectedProject, isLoadingProjectOptions } = useProjectFilter({
        localStorePrefix: 'runs-queue',
    });

    useEffect(() => {
        if (!selectedProject && projectOptions.length) {
            setSelectedProject(projectOptions[0]);
        }
    }, [selectedProject, projectOptions]);

    const projectName = selectedProject?.value ?? '';

    // `currentData` is cleared when the project changes, unlike `data`, which keeps the previous project's queue.
    const { currentData, isFetching, refetch } = useGetQueueQuery(
        { project_name: projectName },
        { skip: !projectName, pollingInterval: QUEUE_POLLING_INTERVAL_MS },
    );
    const { stopRuns, isStopping } = useStopRuns();
    const { columns } = useColumnsDefinitions();

    const queue = (projectName && currentData) || [];

    const { items, actions, collectionProps } = useCollection(queue, {
        filtering: {
            empty: (
                <Box textAlign="center" color="inherit">
                    <b>{t(projectName ? 'runs.queue.empty_message_title' : 'runs.queue.select_project_title')}</b>
                    <Box variant="p" color="inherit">
                        {t(projectName ? 'runs.queue.empty_message_text' : 'runs.queue.select_project_text')}
                    </Box>
                </Box>
            ),
        },
        selection: { trackBy: (item) => item.run.id },
    });

    const selectedRuns = (collectionProps.selectedItems ?? []).map((item) => item.run);

    const stopClickHandle = () => {
        stopRuns(selectedRuns).then(() => actions.setSelectedItems([]));
    };

    return (
        <Table
            {...collectionProps}
            variant="full-page"
            columnDefinitions={columns}
            items={items}
            loading={Boolean(projectName) && !currentData && isFetching}
            loadingText={t('common.loading')}
            selectionType="multi"
            stickyHeader={true}
            header={
                <Header
                    variant="awsui-h1-sticky"
                    counter={projectName && currentData ? `(${currentData.length})` : undefined}
                    description={t('runs.queue.description')}
                    actions={
                        <SpaceBetween size="xs" direction="horizontal">
                            <Button formAction="none" onClick={stopClickHandle} disabled={!selectedRuns.length || isStopping}>
                                {t('common.stop')}
                            </Button>

                            <Button
                                iconName="refresh"
                                disabled={!projectName || isFetching}
                                ariaLabel={t('common.refresh')}
                                onClick={refetch}
                            />
                        </SpaceBetween>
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
                        onChange={({ detail }) => {
                            actions.setSelectedItems([]);
                            setSelectedProject(detail.selectedOption);
                        }}
                        placeholder={t('runs.queue.select_project_placeholder')}
                        statusType={isLoadingProjectOptions ? 'loading' : undefined}
                        loadingText={t('common.loading')}
                        empty={t('runs.queue.no_projects')}
                        filteringType="auto"
                        ariaLabel={t('runs.queue.select_project_placeholder')}
                    />
                </div>
            }
        />
    );
};
