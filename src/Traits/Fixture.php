<?php

declare(strict_types=1);

/**
 * @author      Andreas Knollmann
 * @copyright   Copyright (c) 2014-2026 Softwareentwicklung Andreas Knollmann
 * @license     http://www.opensource.org/licenses/mit-license.php MIT
 */

namespace Infrangible\Import\Traits;

use Magento\Framework\Exception\FileSystemException;
use UnexpectedValueException;

/**
 * Reads the elements of an import from a JSON file with a list of objects (fixture) and records why elements were
 * invalid. The class needs the properties $file (Magento's file driver) and $json (Magento's JSON serializer).
 */
trait Fixture
{
    /** @var string */
    private string $fixtureFile = '';

    /** @var list<string> the reasons why elements are invalid, with their number */
    private array $invalidElementReasons = [];

    /**
     * Sets the JSON file with the elements.
     *
     * @param string $fixtureFile
     *
     * @return void
     */
    public function setFixtureFile(string $fixtureFile): void
    {
        $this->fixtureFile = $fixtureFile;
    }

    /**
     * Returns the reasons why elements were invalid.
     *
     * @return list<string>
     */
    public function getInvalidElementReasons(): array
    {
        return $this->invalidElementReasons;
    }

    /**
     * Reads the elements from the JSON file.
     *
     * @return array
     * @phpstan-return array<int|string, mixed>
     * @throws FileSystemException
     */
    protected function readSourceData(): array
    {
        if ($this->fixtureFile === '') {
            throw new UnexpectedValueException('No fixture file set');
        }

        $elements = $this->json->unserialize($this->file->fileGetContents($this->fixtureFile));

        if (! is_array($elements) || ! array_is_list($elements)) {
            throw new UnexpectedValueException(
                sprintf('The fixture file: %s contains no list of elements', $this->fixtureFile)
            );
        }

        return $elements;
    }

    /**
     * Checks that every element is an object of values.
     *
     * @param array $sourceData
     * @phpstan-param array<int|string, mixed> $sourceData
     *
     * @return void
     */
    protected function validateSourceData(array $sourceData): void
    {
        foreach ($sourceData as $elementNumber => $element) {
            if (! is_array($element) || array_is_list($element)) {
                $this->addSourceInvalidElementReason(
                    $this->variables->intValue($elementNumber),
                    'The element is no object of values'
                );
            }
        }
    }

    /**
     * Returns the element as it is.
     *
     * @param int $sourceElementNumber
     * @param array $sourceElement
     * @phpstan-param array<int|string, mixed> $sourceElement
     *
     * @return array
     * @phpstan-return array<string, mixed>
     */
    protected function transformElement(int $sourceElementNumber, array $sourceElement): array
    {
        $element = [];

        foreach ($sourceElement as $key => $value) {
            $element[(string)$key] = $value;
        }

        return $element;
    }

    /**
     * Elements are identified by all their values; fixtures are imported without caches.
     *
     * @param array $sourceElement
     * @phpstan-param array<int|string, mixed> $sourceElement
     *
     * @return string
     */
    protected function getSourceElementHashKey(array $sourceElement): string
    {
        return hash('sha256', (string)$this->json->serialize($sourceElement));
    }

    /**
     * Elements are identified by all their values; fixtures are imported without caches.
     *
     * @param array $element
     * @phpstan-param array<int|string, mixed> $element
     *
     * @return string
     */
    protected function getTransformedElementHashKey(array $element): string
    {
        return hash('sha256', (string)$this->json->serialize($element));
    }

    /**
     * Records the reason why the element is invalid.
     *
     * @param int $sourceElementNumber
     * @param mixed $sourceElement
     * @param string $reason
     * @param string $severity
     *
     * @return void
     */
    protected function displaySourceInvalidElement(
        int $sourceElementNumber,
        mixed $sourceElement,
        string $reason,
        string $severity = 'error'
    ): void {
        $this->addInvalidElementReason('source', $sourceElementNumber, $reason, $severity);
    }

    /**
     * Records the reason why the element is invalid.
     *
     * @param int $transformedElementNumber
     * @param mixed $transformedElement
     * @param string $reason
     * @param string $severity
     *
     * @return void
     */
    protected function displayTransformedInvalidElement(
        int $transformedElementNumber,
        mixed $transformedElement,
        string $reason,
        string $severity = 'error'
    ): void {
        $this->addInvalidElementReason('element', $transformedElementNumber, $reason, $severity);
    }

    /**
     * Records and logs the reason why an element is invalid.
     *
     * @param string $type
     * @param int $elementNumber
     * @param string $reason
     * @param string $severity
     *
     * @return void
     */
    private function addInvalidElementReason(string $type, int $elementNumber, string $reason, string $severity): void
    {
        $message = sprintf('%s %d: %s', $type, $elementNumber + 1, $reason);

        $this->invalidElementReasons[] = $message;

        $this->logging->log($severity === 'error' ? 'error' : 'warning', $message);
    }

    /**
     * Forgets the fixture file after the run, so that the next run needs its own file.
     *
     * @return void
     */
    protected function cleanup(): void
    {
        $this->fixtureFile = '';
    }
}
