import React, { useEffect } from 'react';
import { useTranslation } from 'react-i18next';

import { Box, Button, Header, SelectCSD, SpaceBetween, Table } from 'components';

import { useBreadcrumbs, useCollection, useNotifications } from 'hooks';
import { useProjectFilter } from 'hooks/useProjectFilter';
import { getServerError } from 'libs';
import { ROUTES } from 'routes';
import { useGetProjectQuery } from 'services/project';
import { useGetQueueQuery, useMoveRunInQueueMutation } from 'services/run';

import { useCheckAvailableProjectPermission } from 'pages/Project/hooks/useCheckAvailableProjectPermission';

import { useStopRuns } from '../List/hooks';
import { getQueuedRunName, getQueueMoveAnchor, TQueueMove } from './helpers';
import { useColumnsDefinitions, useNow } from './hooks';

import styles from './styles.module.scss';

const QUEUE_POLLING_INTERVAL_MS = 10000;

const MOVE_BUTTONS: { move: TQueueMove; labelKey: string; iconName?: 'arrow-up' | 'arrow-down' }[] = [
    { move: 'top', labelKey: 'runs.queue.move_top' },
    { move: 'up', labelKey: 'runs.queue.move_up', iconName: 'arrow-up' },
    { move: 'down', labelKey: 'runs.queue.move_down', iconName: 'arrow-down' },
    { move: 'bottom', labelKey: 'runs.queue.move_bottom' },
];

export const RunQueue: React.FC = () => {
    const { t } = useTranslation();
    const [pushNotification] = useNotifications();
    const now = useNow(QUEUE_POLLING_INTERVAL_MS);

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

    const { data, isLoading, isFetching, refetch } = useGetQueueQuery(
        { project_name: projectName },
        { skip: !projectName, pollingInterval: QUEUE_POLLING_INTERVAL_MS },
    );
    const { data: project } = useGetProjectQuery({ name: projectName }, { skip: !projectName });
    const { isProjectManager } = useCheckAvailableProjectPermission();
    const canMove = !!project && isProjectManager(project);

    const [moveRunInQueue, { isLoading: isMoving }] = useMoveRunInQueueMutation();
    const { stopRuns, isStopping } = useStopRuns();
    const { columns } = useColumnsDefinitions({ now });

    const queue = (projectName && data) || [];

    const { items, actions, collectionProps } = useCollection(queue, {
        filtering: {
            empty: projectName ? (
                <Box textAlign="center" color="inherit">
                    <b>{t('runs.queue.empty_message_title')}</b>
                    <Box variant="p" color="inherit">
                        {t('runs.queue.empty_message_text')}
                    </Box>
                </Box>
            ) : (
                <Box textAlign="center" color="inherit">
                    <b>{t('runs.queue.select_project_title')}</b>
                    <Box variant="p" color="inherit">
                        {t('runs.queue.select_project_text')}
                    </Box>
                </Box>
            ),
        },
        selection: { trackBy: (item) => item.run.id },
    });

    const selectedRunId = collectionProps.selectedItems?.[0]?.run.id;
    const selectedRun = queue.find((item) => item.run.id === selectedRunId);

    const getMoveAnchor = (move: TQueueMove) =>
        selectedRun ? getQueueMoveAnchor(queue, getQueuedRunName(selectedRun), move) : null;

    const moveHandle = (move: TQueueMove) => {
        const anchor = getMoveAnchor(move);

        if (!selectedRun || !anchor) return;

        moveRunInQueue({ project_name: projectName, run_name: getQueuedRunName(selectedRun), ...anchor })
            .unwrap()
            .catch((error) => {
                pushNotification({
                    type: 'error',
                    content: t('common.server_error', { error: getServerError(error) }),
                });
            });
    };

    const stopClickHandle = () => {
        if (!selectedRun) return;

        stopRuns([selectedRun.run]).then(() => {
            actions.setSelectedItems([]);
            refetch();
        });
    };

    return (
        <Table
            {...collectionProps}
            variant="full-page"
            columnDefinitions={columns}
            items={items}
            loading={isLoading}
            loadingText={t('common.loading')}
            selectionType="single"
            stickyHeader={true}
            header={
                <Header
                    variant="awsui-h1-sticky"
                    counter={projectName && data ? `(${data.length})` : undefined}
                    description={t('runs.queue.description')}
                    actions={
                        <SpaceBetween size="xs" direction="horizontal">
                            {MOVE_BUTTONS.map(({ move, labelKey, iconName }) => (
                                <Button
                                    key={move}
                                    formAction="none"
                                    iconName={iconName}
                                    disabled={!canMove || isMoving || !getMoveAnchor(move)}
                                    disabledReason={!canMove && selectedRun ? t('runs.queue.move_not_allowed') : undefined}
                                    onClick={() => moveHandle(move)}
                                >
                                    {t(labelKey)}
                                </Button>
                            ))}

                            <Button formAction="none" onClick={stopClickHandle} disabled={!selectedRun || isStopping}>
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
