<?php

declare(strict_types=1);

/**
 * @author      Andreas Knollmann
 * @copyright   Copyright (c) 2014-2026 Softwareentwicklung Andreas Knollmann
 * @license     http://www.opensource.org/licenses/mit-license.php MIT
 */

namespace Infrangible\Import\Traits;

use Exception;

/**
 * Implements transformData() of an import with one transformed element per source element, see transformElement().
 * For subclasses of Infrangible\Import\Model\Import.
 */
trait TransformElements
{
    /**
     * Transforms every source element into a transformed element.
     *
     * A source element that cannot be transformed becomes invalid with the message of the exception.
     *
     * @param array $sourceData
     * @phpstan-param array<int|string, mixed> $sourceData
     *
     * @return array
     * @phpstan-return array<int, array<string, mixed>>
     */
    protected function transformData(array $sourceData): array
    {
        $transformedData = [];

        foreach ($sourceData as $sourceElementNumber => $sourceElement) {
            $sourceElementNumber = $this->variables->intValue($sourceElementNumber);
            $transformedElementNumber = count($transformedData);

            try {
                $transformedData[$transformedElementNumber] = $this->transformElement(
                    $sourceElementNumber,
                    is_array($sourceElement) ? $sourceElement : []
                );

                $this->addSourceTransformedRelation($sourceElementNumber, $transformedElementNumber);
            } catch (Exception $exception) {
                $this->addSourceInvalidElementReason($sourceElementNumber, $exception->getMessage());
            }
        }

        return $transformedData;
    }

    /**
     * Returns the transformed element of the source element.
     *
     * @param int $sourceElementNumber
     * @param array $sourceElement
     * @phpstan-param array<int|string, mixed> $sourceElement
     *
     * @return array
     * @phpstan-return array<string, mixed>
     * @throws Exception
     */
    abstract protected function transformElement(int $sourceElementNumber, array $sourceElement): array;
}
